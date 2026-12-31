package scyllacdc

import (
	"errors"
	"fmt"
	"reflect"
	"sync"
	"testing"
	"time"

	"github.com/gocql/gocql"
)

var epoch = time.UnixMilli(0).UTC()

// fakeTimeline is a generation source over generations kept in memory: the
// vnode generations, or one table's rows in system.cdc_timestamps and its
// current streams in system.cdc_streams.
type fakeTimeline struct {
	mu        sync.Mutex
	gens      map[int64][][]StreamID
	timesErr  error
	timeCalls int
	genCalls  int
	onGet     func(time.Time)
}

func newFakeTimeline() *fakeTimeline {
	return &fakeTimeline{gens: make(map[int64][][]StreamID)}
}

func (f *fakeTimeline) add(t time.Time, streams ...[]StreamID) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.gens[t.UnixMilli()] = streams
}

func (f *fakeTimeline) remove(t time.Time) {
	f.mu.Lock()
	defer f.mu.Unlock()
	delete(f.gens, t.UnixMilli())
}

func (f *fakeTimeline) setErr(err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.timesErr = err
}

func (f *fakeTimeline) lookups() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.timeCalls
}

func (f *fakeTimeline) fetches() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.genCalls
}

// getGenerationTimes returns the times in map order, so callers must sort.
func (f *fakeTimeline) getGenerationTimes(gocql.Consistency) ([]time.Time, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.timeCalls++
	if f.timesErr != nil {
		return nil, f.timesErr
	}
	times := make([]time.Time, 0, len(f.gens))
	for ms := range f.gens {
		times = append(times, time.UnixMilli(ms).UTC())
	}
	return times, nil
}

func (f *fakeTimeline) getGeneration(t time.Time, _ gocql.Consistency) ([][]StreamID, error) {
	f.mu.Lock()
	f.genCalls++
	onGet := f.onGet
	streams, ok := f.gens[t.UnixMilli()]
	f.mu.Unlock()
	if onGet != nil {
		onGet(t)
	}
	if !ok {
		return nil, fmt.Errorf("no generation at %v", t)
	}
	return streams, nil
}

func (f *fakeTimeline) maybeUpgrade() (generationSource, error) { return f, nil }

// upgradingTimeline upgrades to next, like the pre-4.4 vnode source does
// once the generations are rewritten.
type upgradingTimeline struct {
	*fakeTimeline
	next generationSource
}

func (u *upgradingTimeline) maybeUpgrade() (generationSource, error) { return u.next, nil }

// failingGets fails the next n reads of stream sets.
type failingGets struct {
	*fakeTimeline
	n int
}

func (f *failingGets) getGeneration(t time.Time, consistency gocql.Consistency) ([][]StreamID, error) {
	if f.n > 0 {
		f.n--
		return nil, errors.New("operation timed out")
	}
	return f.fakeTimeline.getGeneration(t, consistency)
}

func wantStreams(t *testing.T, gen *generation, want ...[]StreamID) {
	t.Helper()
	if !reflect.DeepEqual(gen.streams, want) {
		t.Fatalf("generation %v has streams %v, want %v", gen.startTime, gen.streams, want)
	}
}

func ids(ids ...string) []StreamID {
	streams := make([]StreamID, 0, len(ids))
	for _, id := range ids {
		streams = append(streams, StreamID(id))
	}
	return streams
}

func TestNewGenerationSource(t *testing.T) {
	type built struct {
		source  generationSource
		err     error
		tablets map[string]generationSource
		vnodes  generationSource
		created int
	}
	build := func(tables []string, anyUsesTablets bool) *built {
		b := &built{tablets: make(map[string]generationSource), vnodes: newFakeTimeline()}
		b.source, b.err = newGenerationSource(noLogger{}, tables, testBase, anyUsesTablets,
			func(table string) (generationSource, error) {
				b.tablets[table] = newFakeTimeline()
				return b.tablets[table], nil
			},
			func() (generationSource, error) {
				b.created++
				return b.vnodes, nil
			})
		return b
	}

	t.Run("one table on vnodes", func(t *testing.T) {
		b := build([]string{"ks.tbl"}, false)
		hybrid, ok := b.source.(*generationSourceHybrid)
		if b.err != nil || !ok {
			t.Fatalf("got %T, %v; want the hybrid source", b.source, b.err)
		}
		if !hybrid.start.Equal(testBase) || hybrid.startedOnTablets || hybrid.vnodes != b.vnodes || hybrid.tablets != b.tablets["ks.tbl"] || b.created != 1 {
			t.Fatalf("hybrid source %+v, %d vnode sources created", hybrid, b.created)
		}
	})

	t.Run("one table on tablets", func(t *testing.T) {
		b := build([]string{"ks.tbl"}, true)
		hybrid, ok := b.source.(*generationSourceHybrid)
		if b.err != nil || !ok {
			t.Fatalf("got %T, %v; want the hybrid source", b.source, b.err)
		}
		if !hybrid.start.Equal(testBase) || !hybrid.startedOnTablets || hybrid.vnodes != nil || hybrid.tablets != b.tablets["ks.tbl"] || b.created != 0 {
			t.Fatalf("hybrid source %+v, %d vnode sources created", hybrid, b.created)
		}
		if vnodes, err := hybrid.vnodeSource(); err != nil || vnodes != b.vnodes || b.created != 1 {
			t.Fatalf("vnode source %v, %v, %d created; want it created on first use", vnodes, err, b.created)
		}
	})

	t.Run("several tables on vnodes", func(t *testing.T) {
		b := build([]string{"ks.a", "ks.b"}, false)
		guard, ok := b.source.(*generationSourceVnodeTables)
		if b.err != nil || !ok {
			t.Fatalf("got %T, %v; want the multi-table source", b.source, b.err)
		}
		if guard.vnodes != b.vnodes || !reflect.DeepEqual(guard.tables, []string{"ks.a", "ks.b"}) || len(guard.lookups) != 2 ||
			guard.lookups[0] != b.tablets["ks.a"] || guard.lookups[1] != b.tablets["ks.b"] {
			t.Fatalf("multi-table source %+v", guard)
		}
	})

	t.Run("several tables, one on tablets", func(t *testing.T) {
		if b := build([]string{"ks.a", "ks.b"}, true); b.err == nil {
			t.Fatalf("got %T, want an error", b.source)
		}
	})
}

func TestHybridSourceStartedAfterMigrationBeforeSwitch(t *testing.T) {
	g0 := testBase.Add(-time.Hour)
	g1 := testBase
	start := g1.Add(5 * time.Minute)
	g2 := g1.Add(10 * time.Minute)
	ts := g1.Add(20 * time.Minute)
	// Created by a topology change after the switch; holds no changes of the table.
	g3 := g1.Add(25 * time.Minute)
	t2 := g1.Add(40 * time.Minute)

	vnodes := newFakeTimeline()
	vnodes.add(g0, ids("v0"))
	vnodes.add(g1, ids("v1"))
	vnodes.add(g2, ids("v2"))
	vnodes.add(g3, ids("v3"))
	tablets := newFakeTimeline()
	tablets.add(epoch, ids("placeholder"))
	tablets.add(ts, ids("t-a"), ids("t-b"))
	tablets.add(t2, ids("t2-a"), ids("t2-b"), ids("t2-c"))

	vnodeLookups := 0
	hybrid := &generationSourceHybrid{
		logger: noLogger{}, table: "ks.tbl",
		tablets:          tablets,
		startedOnTablets: true,
		newVnodes: func() (generationSource, error) {
			vnodeLookups++
			return vnodes, nil
		},
		now: func() time.Time { return t2.Add(time.Hour) },
	}
	gf := newSteppedFetcher(hybrid, start)

	pushed := mustFetch(t, gf)
	wantPushed(t, pushed, g1, g2, ts, t2)
	wantStreams(t, pushed[0], ids("v1"))
	wantStreams(t, pushed[1], ids("v2"))
	wantStreams(t, pushed[2], ids("t-a"), ids("t-b"))
	wantStreams(t, pushed[3], ids("t2-a"), ids("t2-b"), ids("t2-c"))
	if vnodeLookups != 1 {
		t.Fatalf("created the vnode source %d times", vnodeLookups)
	}
	wantPushed(t, mustFetch(t, gf))
}

func TestHybridSourceStartedAtOrAfterSwitch(t *testing.T) {
	g1 := testBase
	ts := g1.Add(20 * time.Minute)
	g2 := g1.Add(25 * time.Minute)
	t2 := g1.Add(40 * time.Minute)
	now := t2.Add(time.Hour)

	newVnodes := func() *fakeTimeline {
		vnodes := newFakeTimeline()
		vnodes.add(g1, ids("v1"))
		vnodes.add(g2, ids("v2"))
		return vnodes
	}

	t.Run("epoch row listed", func(t *testing.T) {
		for _, start := range []time.Time{ts, ts.Add(5 * time.Minute)} {
			vnodes := newVnodes()
			tablets := newFakeTimeline()
			tablets.add(epoch, ids("placeholder"))
			tablets.add(ts, ids("t-a"))
			tablets.add(t2, ids("t2-a"))
			hybrid := &generationSourceHybrid{
				logger: noLogger{}, table: "ks.tbl",
				tablets: tablets, startedOnTablets: true,
				newVnodes: func() (generationSource, error) { return vnodes, nil },
				now:       func() time.Time { return now },
			}
			gf := newSteppedFetcher(hybrid, start)
			wantPushed(t, mustFetch(t, gf), ts, t2)
			if got := vnodes.fetches(); got != 0 {
				t.Fatalf("start %v: read %d vnode generations", start, got)
			}
		}
	})

	// The stream GC dropped the epoch row, or the table is native to
	// tablets: either way it has no vnode era to read.
	t.Run("no epoch row", func(t *testing.T) {
		tablets := newFakeTimeline()
		tablets.add(ts, ids("t-a"))
		tablets.add(t2, ids("t2-a"))
		hybrid := &generationSourceHybrid{
			logger: noLogger{}, table: "ks.tbl",
			tablets: tablets, startedOnTablets: true,
			newVnodes: func() (generationSource, error) {
				t.Fatal("looked for vnode generations")
				return nil, nil
			},
			now: func() time.Time { return now },
		}
		gf := newSteppedFetcher(hybrid, ts.Add(-5*time.Minute))
		wantPushed(t, mustFetch(t, gf), ts, t2)
	})

	t.Run("epoch row dropped while running", func(t *testing.T) {
		vnodes := newVnodes()
		tablets := newFakeTimeline()
		tablets.add(epoch, ids("placeholder"))
		tablets.add(ts, ids("t-a"))
		hybrid := &generationSourceHybrid{
			logger: noLogger{}, table: "ks.tbl",
			tablets: tablets, vnodes: vnodes,
			now: func() time.Time { return now },
		}
		gf := newSteppedFetcher(hybrid, g1.Add(time.Minute))
		wantPushed(t, mustFetch(t, gf), g1, ts)

		tablets.remove(epoch)
		wantPushed(t, mustFetch(t, gf))
		tablets.add(t2, ids("t2-a"))
		wantPushed(t, mustFetch(t, gf), t2)
	})
}

func TestHybridSourceWhenLookupFails(t *testing.T) {
	g1 := testBase
	start := g1.Add(time.Minute)

	newSource := func(lookupErr error) (*fakeTimeline, *generationSourceHybrid) {
		vnodes := newFakeTimeline()
		vnodes.add(g1, ids("v1"))
		tablets := newFakeTimeline()
		tablets.setErr(lookupErr)
		return tablets, &generationSourceHybrid{
			logger: noLogger{}, table: "ks.tbl",
			tablets: tablets, vnodes: vnodes,
			now: func() time.Time { return start },
		}
	}

	t.Run("failure before the table is listed", func(t *testing.T) {
		_, hybrid := newSource(errors.New("operation timed out"))
		gf := newSteppedFetcher(hybrid, start)
		wantPushed(t, mustFetch(t, gf), g1)
	})

	t.Run("failure after the table is listed", func(t *testing.T) {
		tablets, hybrid := newSource(nil)
		tablets.add(epoch, ids("placeholder"))
		gf := newSteppedFetcher(hybrid, start)
		wantPushed(t, mustFetch(t, gf), g1)

		tablets.setErr(errors.New("operation timed out"))
		pushed, failed := fetchRound(gf)
		if !failed || gf.fatalErr != nil || len(pushed) != 0 {
			t.Fatalf("round failed=%v, fatal error %v, pushed %v; want a failed round to retry",
				failed, gf.fatalErr, startTimes(pushed))
		}
	})

	t.Run("failure when the keyspace used tablets at start", func(t *testing.T) {
		tablets, hybrid := newSource(errors.New("operation timed out"))
		hybrid.vnodes = nil
		hybrid.startedOnTablets = true
		gf := newSteppedFetcher(hybrid, start)
		if _, failed := fetchRound(gf); !failed {
			t.Fatal("round did not fail")
		}
		if tablets.fetches() != 0 {
			t.Fatal("read the table's streams")
		}
	})
}

func TestHybridSourceUpgradesItsVnodeSourceInPlace(t *testing.T) {
	g1 := testBase
	old := newFakeTimeline()
	old.add(g1, ids("old"))
	upgraded := newFakeTimeline()
	upgraded.add(g1, ids("new"))
	hybrid := &generationSourceHybrid{
		logger: noLogger{}, table: "ks.tbl",
		tablets: newFakeTimeline(),
		vnodes:  &upgradingTimeline{fakeTimeline: old, next: upgraded},
		now:     func() time.Time { return g1.Add(time.Hour) },
	}
	gf := newSteppedFetcher(hybrid, g1.Add(time.Minute))
	pushed := mustFetch(t, gf)
	if gf.source != hybrid {
		t.Fatalf("fetcher source = %T, want the hybrid source", gf.source)
	}
	wantPushed(t, pushed, g1)
	wantStreams(t, pushed[0], ids("new"))
}

func TestHybridSourceTakesVnodeGenerationsOnceStartedWhileSwitchIsUnknown(t *testing.T) {
	g1 := testBase
	start := g1.Add(time.Minute)
	g2 := start.Add(time.Minute)

	for _, tc := range []struct {
		name      string
		lookupErr error
		want      []time.Time
	}{
		{"table not listed", nil, []time.Time{g1}},
		{"lookup failed", errors.New("operation timed out"), []time.Time{g1}},
		// A server older than system.cdc_timestamps cannot migrate the table.
		{"server without system.cdc_timestamps", fmt.Errorf("failed to get timestamps for ks.tbl: %w",
			&mockRequestError{code: gocql.ErrCodeInvalid, message: "unconfigured table cdc_timestamps"}), []time.Time{g1, g2}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			vnodes := newFakeTimeline()
			vnodes.add(g1, ids("v1"))
			vnodes.add(g2, ids("v2"))
			tablets := newFakeTimeline()
			tablets.setErr(tc.lookupErr)
			hybrid := &generationSourceHybrid{
				logger: noLogger{}, table: "ks.tbl",
				tablets: tablets, vnodes: vnodes,
				now: func() time.Time { return start },
			}
			gf := newSteppedFetcher(hybrid, start)
			wantPushed(t, mustFetch(t, gf), tc.want...)
		})
	}
}

func TestHybridSourceWaitsWhileOnlyEpochRowIsListed(t *testing.T) {
	g1 := testBase
	start := g1.Add(5 * time.Minute)
	ts := g1.Add(30 * time.Minute)

	vnodes := newFakeTimeline()
	vnodes.add(g1, ids("v1-a", "v1-b"), ids("v1-c"))
	tablets := newFakeTimeline()
	now := start
	hybrid := &generationSourceHybrid{
		logger: noLogger{}, table: "ks.tbl",
		tablets: tablets, vnodes: vnodes,
		now: func() time.Time { return now },
	}
	gf := newSteppedFetcher(hybrid, start)

	pushed := mustFetch(t, gf)
	wantPushed(t, pushed, g1)
	wantStreams(t, pushed[0], ids("v1-a", "v1-b"), ids("v1-c"))

	tablets.add(epoch, ids("placeholder"))
	for i := 0; i < 3; i++ {
		now = now.Add(time.Minute)
		wantPushed(t, mustFetch(t, gf))
	}
	if got := tablets.lookups(); got != 4 {
		t.Fatalf("looked the table up %d times in 4 rounds", got)
	}

	// T_s is written about 2*ring_delay+5 s before it starts.
	now = ts.Add(-65 * time.Second)
	tablets.add(ts, ids("t-a"), ids("t-b"))
	wantPushed(t, mustFetch(t, gf))

	now = ts
	pushed = mustFetch(t, gf)
	wantPushed(t, pushed, ts)
	wantStreams(t, pushed[0], ids("t-a"), ids("t-b"))
	if got := tablets.fetches(); got != 1 {
		t.Fatalf("read %d stream sets of the table, want only T_s's", got)
	}
}

func TestHybridSourceFollowsVnodeGenerationCreatedBeforeSwitch(t *testing.T) {
	g1 := testBase
	start := g1.Add(time.Minute)

	type setup struct {
		vnodes, tablets *fakeTimeline
		gf              *generationFetcher
		now             *time.Time
	}
	newSetup := func(t *testing.T) setup {
		t.Helper()
		vnodes := newFakeTimeline()
		vnodes.add(g1, ids("v1"))
		tablets := newFakeTimeline()
		tablets.add(epoch, ids("placeholder"))
		now := start
		hybrid := &generationSourceHybrid{
			logger: noLogger{}, table: "ks.tbl",
			tablets: tablets, vnodes: vnodes,
			now: func() time.Time { return now },
		}
		gf := newSteppedFetcher(hybrid, start)
		wantPushed(t, mustFetch(t, gf), g1)
		return setup{vnodes, tablets, gf, &now}
	}

	t.Run("vnode generation visible first", func(t *testing.T) {
		s := newSetup(t)
		g2 := start.Add(time.Minute)
		s.vnodes.add(g2, ids("v2"))
		wantPushed(t, mustFetch(t, s.gf))

		*s.now = g2
		pushed := mustFetch(t, s.gf)
		wantPushed(t, pushed, g2)
		wantStreams(t, pushed[0], ids("v2"))

		ts := g2.Add(2 * time.Minute)
		g3 := ts.Add(30 * time.Second)
		*s.now = ts.Add(-65 * time.Second)
		s.tablets.add(ts, ids("t-a"))
		s.vnodes.add(g3, ids("v3"))
		wantPushed(t, mustFetch(t, s.gf))

		*s.now = ts
		wantPushed(t, mustFetch(t, s.gf), ts)
		*s.now = g3.Add(time.Minute)
		wantPushed(t, mustFetch(t, s.gf))
	})

	t.Run("switch visible first", func(t *testing.T) {
		s := newSetup(t)
		ts := start.Add(65 * time.Second)
		s.tablets.add(ts, ids("t-a"))
		wantPushed(t, mustFetch(t, s.gf))

		g2 := start.Add(30 * time.Second)
		s.vnodes.add(g2, ids("v2"))
		pushed := mustFetch(t, s.gf)
		wantPushed(t, pushed, g2)
		wantStreams(t, pushed[0], ids("v2"))

		*s.now = ts
		pushed = mustFetch(t, s.gf)
		wantPushed(t, pushed, ts)
		wantStreams(t, pushed[0], ids("t-a"))
	})
}

func TestHybridSourceRestartedOnTabletsBeforeSwitch(t *testing.T) {
	g1 := testBase
	start := g1.Add(5 * time.Minute)
	g2 := start.Add(time.Minute)
	ts := start.Add(3 * time.Minute)

	newSource := func(tablets *fakeTimeline, now *time.Time) *generationSourceHybrid {
		vnodes := newFakeTimeline()
		vnodes.add(g1, ids("v1"))
		vnodes.add(g2, ids("v2"))
		tablets.add(epoch, ids("placeholder"))
		return &generationSourceHybrid{
			logger: noLogger{}, table: "ks.tbl",
			tablets: tablets, startedOnTablets: true,
			newVnodes: func() (generationSource, error) { return vnodes, nil },
			now:       func() time.Time { return *now },
		}
	}

	t.Run("switch not written yet", func(t *testing.T) {
		tablets := newFakeTimeline()
		now := start
		gf := newSteppedFetcher(newSource(tablets, &now), start)
		wantPushed(t, mustFetch(t, gf), g1)
		now = g2
		wantPushed(t, mustFetch(t, gf), g2)

		tablets.add(ts, ids("t-a"))
		now = ts.Add(-time.Second)
		wantPushed(t, mustFetch(t, gf))
		now = ts
		wantPushed(t, mustFetch(t, gf), ts)
	})

	t.Run("switch written, not started", func(t *testing.T) {
		tablets := newFakeTimeline()
		tablets.add(ts, ids("t-a"))
		now := start
		gf := newSteppedFetcher(newSource(tablets, &now), start)
		wantPushed(t, mustFetch(t, gf), g1, g2)
		now = ts
		wantPushed(t, mustFetch(t, gf), ts)
	})
}

func TestHybridSourceStopsOnMissedBoundary(t *testing.T) {
	g1 := testBase
	start := g1.Add(time.Minute)

	wantMissed := func(t *testing.T, gf *generationFetcher) {
		t.Helper()
		pushed, failed := fetchRound(gf)
		if !failed || len(pushed) != 0 {
			t.Fatalf("round failed=%v, pushed %v; want a failed round", failed, startTimes(pushed))
		}
		if !errors.Is(gf.fatalErr, ErrGenerationBoundaryMissed) {
			t.Fatalf("fatal error = %v, want %v", gf.fatalErr, ErrGenerationBoundaryMissed)
		}
	}

	t.Run("vnode generation taken before the switch was visible", func(t *testing.T) {
		vnodes := newFakeTimeline()
		vnodes.add(g1, ids("v1"))
		tablets := newFakeTimeline()
		now := start
		hybrid := &generationSourceHybrid{
			logger: noLogger{}, table: "ks.tbl",
			tablets: tablets, vnodes: vnodes,
			now: func() time.Time { return now },
		}
		gf := newSteppedFetcher(hybrid, start)
		wantPushed(t, mustFetch(t, gf), g1)

		g2 := start.Add(2 * time.Minute)
		vnodes.add(g2, ids("v2"))
		now = g2
		wantPushed(t, mustFetch(t, gf), g2)

		tablets.add(epoch, ids("placeholder"))
		tablets.add(g2.Add(-30*time.Second), ids("t-a"))
		wantMissed(t, gf)
	})

	t.Run("vnode generation visible after the switch was taken", func(t *testing.T) {
		vnodes := newFakeTimeline()
		vnodes.add(g1, ids("v1"))
		tablets := newFakeTimeline()
		tablets.add(epoch, ids("placeholder"))
		ts := start.Add(2 * time.Minute)
		tablets.add(ts, ids("t-a"))
		now := ts
		hybrid := &generationSourceHybrid{
			logger: noLogger{}, table: "ks.tbl",
			tablets: tablets, vnodes: vnodes,
			now: func() time.Time { return now },
		}
		gf := newSteppedFetcher(hybrid, start)
		wantPushed(t, mustFetch(t, gf), g1, ts)

		vnodes.add(ts.Add(-30*time.Second), ids("v2"))
		wantMissed(t, gf)
	})

	// Both the keyspace's schema and its timestamps came from nodes that had
	// not seen the migration yet.
	lagged := func(t *testing.T, ts, gInForce time.Time) (*fakeTimeline, *generationFetcher) {
		t.Helper()
		vnodes := newFakeTimeline()
		vnodes.add(g1, ids("v1"))
		vnodes.add(gInForce, ids("v2"))
		tablets := newFakeTimeline()
		hybrid := &generationSourceHybrid{
			logger: noLogger{}, table: "ks.tbl",
			tablets: tablets, vnodes: vnodes,
			now: func() time.Time { return ts.Add(time.Hour) },
		}
		gf := newSteppedFetcher(hybrid, gInForce.Add(time.Minute))
		wantPushed(t, mustFetch(t, gf), gInForce)
		tablets.add(epoch, ids("placeholder"))
		tablets.add(ts, ids("t-a"))
		return tablets, gf
	}

	t.Run("lagging start took a vnode generation past the switch", func(t *testing.T) {
		ts := g1.Add(10 * time.Minute)
		_, gf := lagged(t, ts, ts.Add(5*time.Minute))
		wantMissed(t, gf)
	})

	t.Run("lagging start took the vnode generation in force before the switch", func(t *testing.T) {
		ts := g1.Add(10 * time.Minute)
		_, gf := lagged(t, ts, ts.Add(-5*time.Minute))
		wantPushed(t, mustFetch(t, gf), ts)
	})

	t.Run("table native to tablets", func(t *testing.T) {
		t1 := g1
		t3 := g1.Add(20 * time.Minute)
		tablets := newFakeTimeline()
		tablets.add(t1, ids("t1"))
		tablets.add(t3, ids("t3"))
		hybrid := &generationSourceHybrid{
			logger: noLogger{}, table: "ks.tbl",
			tablets: tablets, startedOnTablets: true,
			now: func() time.Time { return t3.Add(time.Hour) },
		}
		gf := newSteppedFetcher(hybrid, start)
		wantPushed(t, mustFetch(t, gf), t1, t3)
		// As with the tablets source alone, a stream set that shows up late is not read.
		tablets.add(g1.Add(10*time.Minute), ids("t2"))
		wantPushed(t, mustFetch(t, gf))
	})
}

func TestHybridSourceIgnoresVnodeFailuresPastSwitch(t *testing.T) {
	g1 := testBase
	ts := g1.Add(10 * time.Minute)
	t2 := ts.Add(10 * time.Minute)

	vnodes := newFakeTimeline()
	vnodes.add(g1, ids("v1"))
	tablets := newFakeTimeline()
	tablets.add(epoch, ids("placeholder"))
	tablets.add(ts, ids("t-a"))
	hybrid := &generationSourceHybrid{
		logger: noLogger{}, table: "ks.tbl",
		tablets: tablets, vnodes: vnodes,
		now: func() time.Time { return t2.Add(time.Hour) },
	}
	gf := newSteppedFetcher(hybrid, g1.Add(time.Minute))

	vnodes.setErr(errors.New("operation timed out"))
	if _, failed := fetchRound(gf); !failed {
		t.Fatal("round did not fail before the switch was taken")
	}
	vnodes.setErr(nil)
	wantPushed(t, mustFetch(t, gf), g1, ts)

	vnodes.setErr(errors.New("operation timed out"))
	tablets.add(t2, ids("t2-a"))
	wantPushed(t, mustFetch(t, gf), t2)
}

func TestHybridSourceRewindsStartAtVnodeGenerationPastSwitch(t *testing.T) {
	g1 := testBase
	ts := g1.Add(10 * time.Minute)
	t2 := ts.Add(5 * time.Minute)
	// Taken before the switch was visible, and saved as the current generation.
	gPast := ts.Add(10 * time.Minute)
	t3 := gPast.Add(10 * time.Minute)

	newSource := func(start time.Time) (*fakeTimeline, *generationSourceHybrid) {
		vnodes := newFakeTimeline()
		vnodes.add(g1, ids("v1"))
		vnodes.add(gPast, ids("v2"))
		tablets := newFakeTimeline()
		tablets.add(epoch, ids("placeholder"))
		tablets.add(ts, ids("t-a"))
		tablets.add(t2, ids("t2-a"))
		tablets.add(t3, ids("t3-a"))
		return tablets, &generationSourceHybrid{
			logger: noLogger{}, table: "ks.tbl", start: start,
			tablets: tablets, startedOnTablets: true,
			newVnodes: func() (generationSource, error) { return vnodes, nil },
			now:       func() time.Time { return t3.Add(time.Hour) },
		}
	}

	t.Run("start at a vnode generation past the switch", func(t *testing.T) {
		_, hybrid := newSource(gPast)
		pushed := mustFetch(t, newSteppedFetcher(hybrid, gPast))
		wantPushed(t, pushed, ts, t2, t3)
		if !pushed[0].fromStart || pushed[1].fromStart || pushed[2].fromStart {
			t.Fatalf("read from their start: %v, %v, %v; want only T_s", pushed[0].fromStart, pushed[1].fromStart, pushed[2].fromStart)
		}
	})

	t.Run("other starts", func(t *testing.T) {
		for _, start := range []time.Time{t2, gPast.Add(time.Second)} {
			_, hybrid := newSource(start)
			pushed := mustFetch(t, newSteppedFetcher(hybrid, start))
			wantPushed(t, pushed, t2, t3)
			if pushed[0].fromStart {
				t.Fatalf("start %v: moved back to %v", start, t2)
			}
		}
	})

	t.Run("switch hidden by a lagging lookup after a failed push", func(t *testing.T) {
		tablets, hybrid := newSource(gPast)
		tablets.remove(t2)
		tablets.remove(t3)
		flaky := &failingGets{fakeTimeline: tablets, n: 1}
		hybrid.tablets = flaky
		gf := newSteppedFetcher(hybrid, gPast)
		if pushed, failed := fetchRound(gf); !failed || len(pushed) != 0 {
			t.Fatalf("round failed=%v, pushed %v; want a failed round", failed, startTimes(pushed))
		}

		tablets.remove(ts)
		pushed := mustFetch(t, gf)
		wantPushed(t, pushed, g1)
		if pushed[0].fromStart {
			t.Fatalf("read %v from its start, before the saved generation", g1)
		}
		tablets.add(ts, ids("t-a"))
		wantPushed(t, mustFetch(t, gf), ts)
	})
}

func TestHybridSourceStartsAtStreamSetWithoutVnodeGenerations(t *testing.T) {
	g1 := testBase
	ts := g1.Add(10 * time.Minute)
	t2 := ts.Add(10 * time.Minute)

	for _, tc := range []struct {
		name  string
		start time.Time
		want  []time.Time
	}{
		{"at the switch", ts, []time.Time{ts, t2}},
		{"at a later stream set", t2, []time.Time{t2}},
		{"before the switch", ts.Add(-time.Minute), nil},
		{"between stream sets", ts.Add(time.Minute), nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			vnodes := newFakeTimeline()
			vnodes.add(g1, ids("v1"))
			vnodes.setErr(errors.New("operation timed out"))
			tablets := newFakeTimeline()
			tablets.add(epoch, ids("placeholder"))
			tablets.add(ts, ids("t-a"))
			tablets.add(t2, ids("t2-a"))
			hybrid := &generationSourceHybrid{
				logger: noLogger{}, table: "ks.tbl", start: tc.start,
				tablets: tablets, startedOnTablets: true,
				newVnodes: func() (generationSource, error) { return vnodes, nil },
				now:       func() time.Time { return t2.Add(time.Hour) },
			}
			pushed, failed := fetchRound(newSteppedFetcher(hybrid, tc.start))
			if failed != (tc.want == nil) {
				t.Fatalf("round failed=%v, pushed %v", failed, startTimes(pushed))
			}
			wantPushed(t, pushed, tc.want...)
		})
	}
}

func TestVnodeTablesSourceTakesGenerationsOnceStarted(t *testing.T) {
	g1 := testBase
	start := g1.Add(time.Minute)
	g2 := start.Add(time.Minute)

	newSource := func(lookupErr error) *generationSourceVnodeTables {
		vnodes := newFakeTimeline()
		vnodes.add(g1, ids("v1"))
		vnodes.add(g2, ids("v2"))
		a, b := newFakeTimeline(), newFakeTimeline()
		a.setErr(lookupErr)
		b.setErr(lookupErr)
		return &generationSourceVnodeTables{
			logger:  noLogger{},
			vnodes:  vnodes,
			tables:  []string{"ks.a", "ks.b"},
			lookups: []generationSource{a, b},
			now:     func() time.Time { return start },
		}
	}

	gf := newSteppedFetcher(newSource(nil), start)
	wantPushed(t, mustFetch(t, gf), g1)

	gf = newSteppedFetcher(newSource(&mockRequestError{code: gocql.ErrCodeInvalid, message: "unconfigured table cdc_timestamps"}), start)
	wantPushed(t, mustFetch(t, gf), g1, g2)
}
