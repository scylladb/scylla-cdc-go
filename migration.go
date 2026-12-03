package scyllacdc

import (
	"fmt"
	"sort"
	"time"

	"github.com/gocql/gocql"
)

// A table migrated from vnodes to tablets is listed in system.cdc_timestamps
// with the unix epoch as its first timestamp. Its changes before its next
// timestamp, the switch, are in the vnode generations. From the switch on,
// they are in the table's tablet streams.
func isEpoch(t time.Time) bool {
	return t.UnixMilli() == 0
}

// generationSourceHybrid reads a single table. Its timeline is the vnode
// generations before the table's switch to tablets, followed by the table's
// tablet stream sets from the switch on. The reader moves from the vnode
// streams to the tablet streams the way it moves between generations.
type generationSourceHybrid struct {
	logger Logger
	table  string

	// Lists the table's timestamps and reads its tablet stream sets.
	tablets generationSource

	// The vnode generations. If the keyspace used tablets when the reader
	// started, newVnodes creates this the first time it is needed.
	vnodes    generationSource
	newVnodes func() (generationSource, error)

	startedOnTablets bool

	// What system.cdc_timestamps has shown so far. Nodes answer from their
	// own state, so a lookup can lag; this only moves forward.
	listed     bool
	migrated   bool
	switchTime time.Time

	lookupFailing bool
	// The last lookup failed because the server has no system.cdc_timestamps.
	noTimestampsTable bool

	now func() time.Time
}

func nowOr(now func() time.Time) time.Time {
	if now != nil {
		return now()
	}
	return time.Now()
}

func (gs *generationSourceHybrid) hasVnodeEra() bool {
	return gs.migrated || !gs.startedOnTablets
}

func (gs *generationSourceHybrid) isTabletEra(t time.Time) bool {
	return !gs.switchTime.IsZero() && !t.Before(gs.switchTime)
}

func (gs *generationSourceHybrid) getGenerationTimes(consistency gocql.Consistency) ([]time.Time, error) {
	rows, err := gs.tablets.getGenerationTimes(consistency)
	if err != nil {
		if gs.listed || gs.startedOnTablets {
			return nil, err
		}
		// Not listed so far: the table is on vnodes, or the server has no
		// system.cdc_timestamps.
		if !gs.lookupFailing {
			gs.logger.Printf("reading vnode generations for %s, looking it up in %s failed: %s", gs.table, timestampsTableForTablets, err)
		}
		gs.lookupFailing = true
		gs.noTimestampsTable = isTableMissingError(err)
		rows = nil
	} else {
		gs.lookupFailing = false
		gs.noTimestampsTable = false
	}
	tabletTimes := gs.observe(rows)

	// While the switch is unknown or has not started, a boundary is taken
	// only once it has started.
	now := nowOr(gs.now)
	holdVnodes := gs.switchTime.IsZero() && !gs.noTimestampsTable
	holdTablets := gs.hasVnodeEra() && now.Before(gs.switchTime)

	var times []time.Time
	if gs.hasVnodeEra() {
		vnodes, err := gs.vnodeSource()
		if err != nil {
			return nil, err
		}
		vnodeTimes, err := vnodes.getGenerationTimes(consistency)
		if err != nil {
			return nil, err
		}
		for _, t := range vnodeTimes {
			if !gs.isTabletEra(t) && (!holdVnodes || !t.After(now)) {
				times = append(times, t)
			}
		}
	}
	if !holdTablets {
		for _, t := range tabletTimes {
			if gs.isTabletEra(t) {
				times = append(times, t)
			}
		}
	}
	return times, nil
}

// observe records a lookup of the table's timestamps and returns them sorted,
// without the epoch.
func (gs *generationSourceHybrid) observe(rows []time.Time) []time.Time {
	if len(rows) == 0 {
		return nil
	}
	times := append([]time.Time(nil), rows...)
	sort.Sort(timeList(times))
	gs.listed = true
	if isEpoch(times[0]) {
		if !gs.migrated {
			gs.migrated = true
			gs.logger.Printf("%s was migrated from vnodes to tablets, reading vnode generations until its switch to tablets", gs.table)
		}
		times = times[1:]
	}
	if gs.switchTime.IsZero() && len(times) > 0 {
		gs.switchTime = times[0]
		if gs.hasVnodeEra() {
			gs.logger.Printf("%s switches from vnode generations to its tablet streams at %v", gs.table, gs.switchTime)
		}
	}
	return times
}

func (gs *generationSourceHybrid) getGeneration(genTime time.Time, consistency gocql.Consistency) ([][]StreamID, error) {
	if gs.isTabletEra(genTime) {
		return gs.tablets.getGeneration(genTime, consistency)
	}
	vnodes, err := gs.vnodeSource()
	if err != nil {
		return nil, err
	}
	return vnodes.getGeneration(genTime, consistency)
}

// maybeUpgrade upgrades the vnode generations in place: the fetcher replaces
// its source with the returned one.
func (gs *generationSourceHybrid) maybeUpgrade() (generationSource, error) {
	if gs.vnodes == nil {
		return gs, nil
	}
	vnodes, err := gs.vnodes.maybeUpgrade()
	if err != nil {
		return gs, err
	}
	gs.vnodes = vnodes
	return gs, nil
}

func (gs *generationSourceHybrid) vnodeSource() (generationSource, error) {
	if gs.vnodes != nil {
		return gs.vnodes, nil
	}
	if gs.newVnodes == nil {
		return nil, fmt.Errorf("no vnode generations to read %s from", gs.table)
	}
	vnodes, err := gs.newVnodes()
	if err != nil {
		return nil, fmt.Errorf("failed to find the vnode generations for %s: %w", gs.table, err)
	}
	gs.vnodes = vnodes
	return vnodes, nil
}
