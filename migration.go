package scyllacdc

import (
	"errors"
	"fmt"
	"sort"
	"time"

	"github.com/gocql/gocql"
)

// ErrTableMigratedToTablets is returned by Reader.Run when a reader of several
// tables finds that one of them was migrated from vnodes to tablets. Such a
// reader reads only the vnode generations, and NewReader refuses it once one
// of its tables uses tablets. Each of the tables has to be read by a Reader of
// its own, which follows the table through its migration.
//
// These readers must not share a saved current generation: give each one
// a ProgressManager of its own, for example a TableBackedProgressManager with
// its own application name. To go on from where the stopped reader was, save
// its current generation with StartGeneration in the ProgressManager of each
// new reader before creating the reader. The new readers may then read again
// some changes that the stopped reader had already read.
var ErrTableMigratedToTablets = errors.New("a table read together with other tables was migrated from vnodes to tablets")

// ErrGenerationBoundaryMissed is returned by Reader.Run when a generation of
// a table that is or was being migrated from vnodes to tablets, or the table's
// switch to tablets, became visible only after the reader had moved past its
// start. The reader stops instead of skipping the changes after it. The error
// names the boundary.
//
// If the boundary is the switch, a reader started again from the saved
// progress reads the table's changes from the switch on. Otherwise, it does
// not: save the boundary as the current generation, with
// ProgressManager.StartGeneration, before starting the reader again.
var ErrGenerationBoundaryMissed = errors.New("a generation became visible after the reader had moved past its start")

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
	// Where the reader starts.
	start time.Time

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

	// The vnode generations read in the last fetch round.
	vnodeTimes []time.Time

	// The boundaries handed out to the fetcher.
	fetched          map[int64]bool
	firstFetched     time.Time
	lastFetched      time.Time
	lastFetchedVnode time.Time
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
	gs.vnodeTimes = nil
	if gs.hasVnodeEra() {
		vnodeTimes, err := gs.vnodeGenerationTimes(consistency)
		if err != nil {
			if !gs.pastVnodeEra(tabletTimes) {
				return nil, err
			}
			gs.logger.Printf("reading only the tablet streams of %s, which is past its switch to tablets: reading the vnode generations failed: %s", gs.table, err)
		}
		gs.vnodeTimes = vnodeTimes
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
	if err := gs.checkNonePassed(times); err != nil {
		return nil, err
	}
	return times, nil
}

// checkNonePassed fails if the reader took a vnode generation from the switch
// on, or if a boundary lies between two handed-out ones without having been
// handed out itself. The fetcher has moved past it and would never push it.
func (gs *generationSourceHybrid) checkNonePassed(times []time.Time) error {
	if !gs.listed || !gs.hasVnodeEra() {
		return nil
	}
	if gs.isTabletEra(gs.lastFetchedVnode) {
		return &fatalSourceError{fmt.Errorf(
			"%w: the switch of %s to tablets at %v became visible only after the reader took the vnode generation starting at %v; start the reader again to read the changes from the switch on",
			ErrGenerationBoundaryMissed, gs.table, gs.switchTime, gs.lastFetchedVnode,
		)}
	}
	for _, t := range times {
		if t.After(gs.firstFetched) && t.Before(gs.lastFetched) && !gs.fetched[t.UnixNano()] {
			return &fatalSourceError{fmt.Errorf(
				"%w: %s has a generation starting at %v, visible only after the reader took the one starting at %v; to read the changes in it, save %v as the current generation and start the reader again",
				ErrGenerationBoundaryMissed, gs.table, t, gs.lastFetched, t,
			)}
		}
	}
	return nil
}

// pastVnodeEra tells if the reader no longer needs the vnode generations: it
// took the switch or a later stream set of the table, or starts at one.
func (gs *generationSourceHybrid) pastVnodeEra(tabletTimes []time.Time) bool {
	if !gs.lastFetched.IsZero() {
		return gs.isTabletEra(gs.lastFetched)
	}
	for _, t := range tabletTimes {
		if t.Equal(gs.start) {
			return true
		}
	}
	return false
}

// rewoundStart moves a start at a vnode generation past the switch back to
// the switch.
func (gs *generationSourceHybrid) rewoundStart() (time.Time, bool) {
	if !gs.isTabletEra(gs.start) {
		return time.Time{}, false
	}
	for _, t := range gs.vnodeTimes {
		if t.Equal(gs.start) {
			gs.logger.Printf("reading %s from its switch to tablets at %v: the saved generation, the vnode generation starting at %v, is past the switch", gs.table, gs.switchTime, gs.start)
			return gs.switchTime, true
		}
	}
	return time.Time{}, false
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
	var streams [][]StreamID
	var err error
	if gs.isTabletEra(genTime) {
		streams, err = gs.tablets.getGeneration(genTime, consistency)
	} else {
		var vnodes generationSource
		if vnodes, err = gs.vnodeSource(); err == nil {
			streams, err = vnodes.getGeneration(genTime, consistency)
		}
		if err == nil && genTime.After(gs.lastFetchedVnode) {
			gs.lastFetchedVnode = genTime
		}
	}
	if err != nil {
		return nil, err
	}

	if gs.fetched == nil {
		gs.fetched = make(map[int64]bool)
	}
	gs.fetched[genTime.UnixNano()] = true
	if gs.firstFetched.IsZero() || genTime.Before(gs.firstFetched) {
		gs.firstFetched = genTime
	}
	if genTime.After(gs.lastFetched) {
		gs.lastFetched = genTime
	}
	return streams, nil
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

func (gs *generationSourceHybrid) vnodeGenerationTimes(consistency gocql.Consistency) ([]time.Time, error) {
	vnodes, err := gs.vnodeSource()
	if err != nil {
		return nil, err
	}
	return vnodes.getGenerationTimes(consistency)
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

// generationSourceVnodeTables reads the vnode generations for several tables.
// It cannot follow a table into its tablet streams, so it stops the reader
// once one of the tables is listed in system.cdc_timestamps.
type generationSourceVnodeTables struct {
	logger  Logger
	vnodes  generationSource
	tables  []string
	lookups []generationSource
	failing []bool
	now     func() time.Time
}

func (gs *generationSourceVnodeTables) getGenerationTimes(consistency gocql.Consistency) ([]time.Time, error) {
	if gs.failing == nil {
		gs.failing = make([]bool, len(gs.lookups))
	}
	hold := false
	for i, lookup := range gs.lookups {
		rows, err := lookup.getGenerationTimes(consistency)
		if err != nil {
			if !gs.failing[i] {
				gs.logger.Printf("cannot tell if %s was migrated to tablets, looking it up in %s failed: %s", gs.tables[i], timestampsTableForTablets, err)
			}
			gs.failing[i] = true
			hold = hold || !isTableMissingError(err)
			continue
		}
		gs.failing[i] = false
		hold = true
		if len(rows) > 0 {
			return nil, &fatalSourceError{fmt.Errorf(
				"%w: %s is listed in %s; read each of the tables with a Reader of its own, starting from the current generation of this one",
				ErrTableMigratedToTablets, gs.tables[i], timestampsTableForTablets,
			)}
		}
	}

	times, err := gs.vnodes.getGenerationTimes(consistency)
	if err != nil || !hold {
		return times, err
	}
	// A table's switch may be pending: as in generationSourceHybrid, take a
	// vnode generation only once it has started.
	now := nowOr(gs.now)
	var started []time.Time
	for _, t := range times {
		if !t.After(now) {
			started = append(started, t)
		}
	}
	return started, nil
}

func (gs *generationSourceVnodeTables) getGeneration(genTime time.Time, consistency gocql.Consistency) ([][]StreamID, error) {
	return gs.vnodes.getGeneration(genTime, consistency)
}

func (gs *generationSourceVnodeTables) maybeUpgrade() (generationSource, error) {
	vnodes, err := gs.vnodes.maybeUpgrade()
	if err != nil {
		return gs, err
	}
	gs.vnodes = vnodes
	return gs, nil
}
