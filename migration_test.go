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
		b.source, b.err = newGenerationSource(noLogger{}, tables, anyUsesTablets,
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
		if hybrid.startedOnTablets || hybrid.vnodes != b.vnodes || hybrid.tablets != b.tablets["ks.tbl"] || b.created != 1 {
			t.Fatalf("hybrid source %+v, %d vnode sources created", hybrid, b.created)
		}
	})

	t.Run("one table on tablets", func(t *testing.T) {
		b := build([]string{"ks.tbl"}, true)
		hybrid, ok := b.source.(*generationSourceHybrid)
		if b.err != nil || !ok {
			t.Fatalf("got %T, %v; want the hybrid source", b.source, b.err)
		}
		if !hybrid.startedOnTablets || hybrid.vnodes != nil || hybrid.tablets != b.tablets["ks.tbl"] || b.created != 0 {
			t.Fatalf("hybrid source %+v, %d vnode sources created", hybrid, b.created)
		}
		if vnodes, err := hybrid.vnodeSource(); err != nil || vnodes != b.vnodes || b.created != 1 {
			t.Fatalf("vnode source %v, %v, %d created; want it created on first use", vnodes, err, b.created)
		}
	})

	t.Run("several tables on vnodes", func(t *testing.T) {
		b := build([]string{"ks.a", "ks.b"}, false)
		if b.err != nil || b.source != b.vnodes {
			t.Fatalf("got %T, %v; want the vnode source", b.source, b.err)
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
		if !failed || len(pushed) != 0 {
			t.Fatalf("round failed=%v, pushed %v; want a failed round to retry",
				failed, startTimes(pushed))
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
	}
	gf := newSteppedFetcher(hybrid, g1.Add(time.Minute))
	pushed := mustFetch(t, gf)
	if gf.source != hybrid {
		t.Fatalf("fetcher source = %T, want the hybrid source", gf.source)
	}
	wantPushed(t, pushed, g1)
	wantStreams(t, pushed[0], ids("new"))
}
