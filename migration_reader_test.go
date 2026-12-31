package scyllacdc

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gocql/gocql"
)

type readerEvent struct {
	kind   string // create, ack, end, query or fetch
	gen    time.Time
	stream string
	at     gocql.UUID // the acknowledged window end, or the query's begin
}

type readerLog struct {
	mu     sync.Mutex
	events []readerEvent
}

func (l *readerLog) add(e readerEvent) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.events = append(l.events, e)
}

func (l *readerLog) snapshot() []readerEvent {
	l.mu.Lock()
	defer l.mu.Unlock()
	return append([]readerEvent(nil), l.events...)
}

type loggingConsumerFactory struct{ log *readerLog }

func (f loggingConsumerFactory) CreateChangeConsumer(_ context.Context, input CreateChangeConsumerInput) (ChangeConsumer, error) {
	c := &loggingConsumer{log: f.log, gen: input.ProgressReporter.gen, stream: string(input.StreamID)}
	f.log.add(readerEvent{kind: "create", gen: c.gen, stream: c.stream})
	return c, nil
}

type loggingConsumer struct {
	log    *readerLog
	gen    time.Time
	stream string
}

func (c *loggingConsumer) Consume(context.Context, Change) error { return nil }

func (c *loggingConsumer) Empty(_ context.Context, ack gocql.UUID) error {
	c.log.add(readerEvent{kind: "ack", gen: c.gen, stream: c.stream, at: ack})
	return nil
}

func (c *loggingConsumer) End() error {
	c.log.add(readerEvent{kind: "end", gen: c.gen, stream: c.stream})
	return nil
}

type generationsProgressManager struct {
	noProgressManager
	mu      sync.Mutex
	current time.Time
	saved   map[string]Progress
	started []time.Time
	gets    []string
	onStart func(time.Time)
}

func progressKey(gen time.Time, table string, stream StreamID) string {
	return fmt.Sprintf("%d/%s/%s", gen.UnixMilli(), table, stream)
}

func (pm *generationsProgressManager) GetCurrentGeneration(context.Context) (time.Time, error) {
	pm.mu.Lock()
	defer pm.mu.Unlock()
	return pm.current, nil
}

func (pm *generationsProgressManager) StartGeneration(_ context.Context, gen time.Time) error {
	pm.mu.Lock()
	pm.started = append(pm.started, gen)
	pm.current = gen
	onStart := pm.onStart
	pm.mu.Unlock()
	if onStart != nil {
		onStart(gen)
	}
	return nil
}

func (pm *generationsProgressManager) GetProgress(_ context.Context, gen time.Time, table string, stream StreamID) (Progress, error) {
	pm.mu.Lock()
	defer pm.mu.Unlock()
	key := progressKey(gen, table, stream)
	pm.gets = append(pm.gets, key)
	return pm.saved[key], nil
}

func (pm *generationsProgressManager) startedGenerations() []time.Time {
	pm.mu.Lock()
	defer pm.mu.Unlock()
	return append([]time.Time(nil), pm.started...)
}

func (pm *generationsProgressManager) progressLookups() []string {
	pm.mu.Lock()
	defer pm.mu.Unlock()
	return append([]string(nil), pm.gets...)
}

func newMigrationTestReader(tables []string, source generationSource, start time.Time, pm ProgressManager, log *readerLog, confidence time.Duration) *Reader {
	gf := newTestGenerationFetcher(2*time.Millisecond, 2*time.Millisecond, source)
	gf.lastTime = start
	return &Reader{
		config: &ReaderConfig{
			TableNames:            tables,
			ChangeConsumerFactory: loggingConsumerFactory{log},
			ProgressManager:       pm,
			Logger:                noLogger{},
			Advanced: AdvancedReaderConfig{
				QueryTimeWindowSize:  time.Minute,
				ConfidenceWindowSize: confidence,
				PostEmptyQueryDelay:  5 * time.Millisecond,
			},
		},
		genFetcher: gf,
		readFrom:   start,
		stoppedCh:  make(chan struct{}),
		fetchTTLFunc: func(*gocql.Session, string, string) (int64, error) {
			return 0, nil
		},
		queryRangeFunc: func(begin, _ gocql.UUID) (cdcIterator, error) {
			log.add(readerEvent{kind: "query", at: begin})
			return emptyIterator{}, nil
		},
	}
}

func runReader(t *testing.T, reader *Reader) (wait func() error) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	t.Cleanup(cancel)
	done := make(chan error, 1)
	go func() { done <- reader.Run(ctx) }()
	return func() error {
		t.Helper()
		select {
		case err := <-done:
			return err
		case <-ctx.Done():
			t.Fatal("the reader did not stop")
			return nil
		}
	}
}

func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(time.Millisecond)
	}
}

// firstQueryAfter returns the begin of the first query logged after index i.
func firstQueryAfter(events []readerEvent, i int) (gocql.UUID, bool) {
	for _, e := range events[i+1:] {
		if e.kind == "query" {
			return e.at, true
		}
	}
	return gocql.UUID{}, false
}

func TestReaderMovesToTabletStreamsAfterVnodeStreamsReachSwitch(t *testing.T) {
	now := time.Now().Truncate(time.Millisecond)
	g1 := now.Add(-time.Minute)
	start := now.Add(-30 * time.Second)
	isVnode := map[string]bool{"v1-a": true, "v1-b": true, "v1-c": true}
	isTablet := map[string]bool{"t-a": true, "t-b": true}

	vnodes := newFakeTimeline()
	vnodes.add(g1, ids("v1-a", "v1-b"), ids("v1-c"))
	tablets := newFakeTimeline()
	log := &readerLog{}
	tablets.onGet = func(gen time.Time) { log.add(readerEvent{kind: "fetch", gen: gen}) }
	hybrid := &generationSourceHybrid{logger: noLogger{}, table: "ks.tbl", tablets: tablets, vnodes: vnodes}

	pm := &generationsProgressManager{}
	// The vnode streams trail the clock by the confidence window, so they
	// are still behind T_s when the source takes it.
	reader := newMigrationTestReader([]string{"ks.tbl"}, hybrid, start, pm, log, time.Second)
	var switchMillis atomic.Int64
	pm.onStart = func(gen time.Time) {
		if gen.UnixMilli() == switchMillis.Load() {
			reader.StopAt(gen.Add(100 * time.Millisecond))
		}
	}
	wait := runReader(t, reader)

	waitFor(t, "the vnode generation to start", func() bool { return len(pm.startedGenerations()) == 1 })
	tablets.add(epoch, ids("placeholder"))
	lookups := tablets.lookups()
	waitFor(t, "a full round with the epoch row", func() bool { return tablets.lookups() >= lookups+2 })
	if started := pm.startedGenerations(); len(started) != 1 {
		t.Fatalf("started generations %v with only the epoch row listed", started)
	}

	ts := time.Now().Add(200 * time.Millisecond).Truncate(time.Millisecond)
	switchMillis.Store(ts.UnixMilli())
	tablets.add(ts, ids("t-a"), ids("t-b"))
	if err := wait(); err != nil {
		t.Fatalf("Run error = %v", err)
	}

	if started := pm.startedGenerations(); len(started) != 2 || !started[0].Equal(g1) || !started[1].Equal(ts) {
		t.Fatalf("started generations %v, want %v and %v", started, g1, ts)
	}

	events := log.snapshot()
	switchID := gocql.MinTimeUUID(ts)
	fetchedSwitch, firstTabletCreate := -1, -1
	for i, e := range events {
		if e.kind == "fetch" && e.gen.Equal(ts) && fetchedSwitch < 0 {
			fetchedSwitch = i
		}
		if e.kind == "create" && e.gen.Equal(ts) && firstTabletCreate < 0 {
			firstTabletCreate = i
		}
	}
	if fetchedSwitch < 0 || firstTabletCreate < fetchedSwitch {
		t.Fatalf("T_s fetched at event %d, first tablet consumer at event %d", fetchedSwitch, firstTabletCreate)
	}

	reached := make(map[string]bool)
	ended := make(map[string]bool)
	behindAfterFetch := false
	for i, e := range events {
		switch e.kind {
		case "fetch":
			if isEpoch(e.gen) {
				t.Errorf("read the placeholder stream set")
			}
		case "create":
			expected := (e.gen.Equal(g1) && isVnode[e.stream]) || (e.gen.Equal(ts) && isTablet[e.stream])
			if !expected {
				t.Errorf("consumer for stream %s in generation %v", e.stream, e.gen)
			}
		case "ack", "end":
			if !isVnode[e.stream] {
				continue
			}
			if i > firstTabletCreate {
				t.Errorf("vnode stream %s still read after the tablet streams started", e.stream)
			}
			if e.kind == "end" {
				ended[e.stream] = true
				continue
			}
			if CompareTimeUUID(e.at, switchID) >= 0 {
				reached[e.stream] = true
			} else if i > fetchedSwitch {
				behindAfterFetch = true
			}
		case "query":
			if i > firstTabletCreate && CompareTimeUUID(e.at, switchID) < 0 {
				t.Errorf("tablet streams read from %v, before T_s %v", e.at.Time(), ts)
			}
		}
	}
	for stream := range isVnode {
		if !reached[stream] || !ended[stream] {
			t.Errorf("vnode stream %s: read up to T_s %v, ended %v, before the tablet streams started", stream, reached[stream], ended[stream])
		}
	}
	if !behindAfterFetch {
		t.Errorf("the vnode streams were past T_s when it was taken, so nothing had to wait")
	}
	if first, ok := firstQueryAfter(events, firstTabletCreate); !ok || first != switchID {
		t.Errorf("tablet streams first read from %v, want T_s %v", first.Time(), ts)
	}
}

func TestReaderResumesVnodeEraFromSavedProgress(t *testing.T) {
	now := time.Now().Truncate(time.Millisecond)
	g1 := now.Add(-3 * time.Minute)
	saved := gocql.MinTimeUUID(now.Add(-2 * time.Minute))
	ts := now.Add(-time.Minute)

	vnodes := newFakeTimeline()
	vnodes.add(g1, ids("v1-a", "v1-b"))
	tablets := newFakeTimeline()
	tablets.add(epoch, ids("placeholder"))
	tablets.add(ts, ids("t-a"))
	hybrid := &generationSourceHybrid{
		logger: noLogger{}, table: "ks.tbl",
		tablets: tablets, startedOnTablets: true,
		newVnodes: func() (generationSource, error) { return vnodes, nil },
	}

	pm := &generationsProgressManager{current: g1, saved: map[string]Progress{
		progressKey(g1, "ks.tbl", StreamID("v1-a")): {saved},
		progressKey(g1, "ks.tbl", StreamID("v1-b")): {saved},
	}}
	readFrom, err := determineStartTimestamp(context.Background(), &ReaderConfig{ProgressManager: pm, Logger: noLogger{}})
	if err != nil || !readFrom.Equal(g1) {
		t.Fatalf("start = %v, %v; want the saved generation %v", readFrom, err, g1)
	}

	log := &readerLog{}
	reader := newMigrationTestReader([]string{"ks.tbl"}, hybrid, readFrom, pm, log, time.Millisecond)
	pm.onStart = func(gen time.Time) {
		if gen.Equal(ts) {
			reader.StopAt(ts.Add(10 * time.Second))
		}
	}
	if err := runReader(t, reader)(); err != nil {
		t.Fatalf("Run error = %v", err)
	}

	if started := pm.startedGenerations(); len(started) != 2 || !started[0].Equal(g1) || !started[1].Equal(ts) {
		t.Fatalf("started generations %v, want %v and %v", started, g1, ts)
	}
	wantLookups := []string{
		progressKey(g1, "ks.tbl", StreamID("v1-a")),
		progressKey(g1, "ks.tbl", StreamID("v1-b")),
		progressKey(ts, "ks.tbl", StreamID("t-a")),
	}
	if got := pm.progressLookups(); !reflect.DeepEqual(got, wantLookups) {
		t.Fatalf("progress lookups %v, want %v", got, wantLookups)
	}

	events := log.snapshot()
	if first, ok := firstQueryAfter(events, -1); !ok || first != saved {
		t.Errorf("vnode streams first read from %v, want the saved progress %v", first.Time(), saved.Time())
	}
	for i, e := range events {
		if e.kind == "create" && e.gen.Equal(ts) {
			if first, ok := firstQueryAfter(events, i); !ok || first != gocql.MinTimeUUID(ts) {
				t.Errorf("tablet streams first read from %v, want T_s %v", first.Time(), ts)
			}
			break
		}
	}
}

func TestReaderRestartedFromLateGenerationSavedAsCurrent(t *testing.T) {
	now := time.Now().Truncate(time.Millisecond)
	g1 := now.Add(-5 * time.Minute)
	// Became visible only after the reader had taken T_s.
	late := now.Add(-4 * time.Minute)
	ts := now.Add(-3 * time.Minute)
	saved := gocql.MinTimeUUID(now.Add(-2 * time.Minute))

	vnodes := newFakeTimeline()
	vnodes.add(g1, ids("v1"))
	vnodes.add(late, ids("late"))
	tablets := newFakeTimeline()
	tablets.add(epoch, ids("placeholder"))
	tablets.add(ts, ids("t-a"))
	hybrid := &generationSourceHybrid{
		logger: noLogger{}, table: "ks.tbl",
		tablets: tablets, startedOnTablets: true,
		newVnodes: func() (generationSource, error) { return vnodes, nil },
	}

	pm := &generationsProgressManager{saved: map[string]Progress{
		progressKey(ts, "ks.tbl", StreamID("t-a")): {saved},
	}}
	if err := pm.StartGeneration(context.Background(), late); err != nil {
		t.Fatal(err)
	}
	readFrom, err := determineStartTimestamp(context.Background(), &ReaderConfig{ProgressManager: pm, Logger: noLogger{}})
	if err != nil || !readFrom.Equal(late) {
		t.Fatalf("start = %v, %v; want the saved generation %v", readFrom, err, late)
	}

	log := &readerLog{}
	reader := newMigrationTestReader([]string{"ks.tbl"}, hybrid, readFrom, pm, log, time.Millisecond)
	pm.onStart = func(gen time.Time) {
		if gen.Equal(ts) {
			reader.StopAt(now.Add(-time.Minute))
		}
	}
	if err := runReader(t, reader)(); err != nil {
		t.Fatalf("Run error = %v", err)
	}

	if started := pm.startedGenerations(); len(started) != 3 || !started[1].Equal(late) || !started[2].Equal(ts) {
		t.Fatalf("started generations %v, want %v and %v after the one saved by hand", started, late, ts)
	}
	events := log.snapshot()
	for i, e := range events {
		if e.kind != "create" {
			continue
		}
		want := gocql.MinTimeUUID(late)
		if e.gen.Equal(ts) {
			want = saved
		}
		if first, ok := firstQueryAfter(events, i); !ok || first != want {
			t.Errorf("stream %s first read from %v, want %v", e.stream, first.Time(), want.Time())
		}
	}
}

func TestReaderStartsFromSwitchInsteadOfVnodeGenerationPastIt(t *testing.T) {
	now := time.Now().Truncate(time.Millisecond)
	g1 := now.Add(-5 * time.Minute)
	ts := now.Add(-3 * time.Minute)
	gPast := now.Add(-2 * time.Minute)

	vnodes := newFakeTimeline()
	vnodes.add(g1, ids("v1"))
	vnodes.add(gPast, ids("v2"))
	tablets := newFakeTimeline()
	tablets.add(epoch, ids("placeholder"))
	tablets.add(ts, ids("t-a"))
	hybrid := &generationSourceHybrid{
		logger: noLogger{}, table: "ks.tbl",
		tablets: tablets, startedOnTablets: true,
		newVnodes: func() (generationSource, error) { return vnodes, nil },
	}

	// Saved by a reader that took gPast before the switch was visible.
	pm := &generationsProgressManager{current: gPast}
	readFrom, err := determineStartTimestamp(context.Background(), &ReaderConfig{ProgressManager: pm, Logger: noLogger{}})
	if err != nil || !readFrom.Equal(gPast) {
		t.Fatalf("start = %v, %v; want the saved generation %v", readFrom, err, gPast)
	}
	hybrid.start = readFrom

	log := &readerLog{}
	reader := newMigrationTestReader([]string{"ks.tbl"}, hybrid, readFrom, pm, log, time.Millisecond)
	pm.onStart = func(time.Time) { reader.StopAt(now.Add(-time.Minute)) }
	if err := runReader(t, reader)(); err != nil {
		t.Fatalf("Run error = %v", err)
	}

	if started := pm.startedGenerations(); len(started) != 1 || !started[0].Equal(ts) {
		t.Fatalf("started generations %v, want only T_s %v", started, ts)
	}
	if first, ok := firstQueryAfter(log.snapshot(), -1); !ok || first != gocql.MinTimeUUID(ts) {
		t.Errorf("tablet streams first read from %v, want T_s %v", first.Time(), ts)
	}
}

func TestReaderOfSeveralTablesStopsWhenOneIsMigrated(t *testing.T) {
	now := time.Now().Truncate(time.Millisecond)
	g1 := now.Add(-time.Minute)
	start := now.Add(-30 * time.Second)

	vnodes := newFakeTimeline()
	vnodes.add(g1, ids("v1"))
	a, b := newFakeTimeline(), newFakeTimeline()
	guard := &generationSourceVnodeTables{
		logger:  noLogger{},
		vnodes:  vnodes,
		tables:  []string{"ks.a", "ks.b"},
		lookups: []generationSource{a, b},
	}
	pm := &generationsProgressManager{}
	log := &readerLog{}
	reader := newMigrationTestReader([]string{"ks.a", "ks.b"}, guard, start, pm, log, time.Millisecond)
	wait := runReader(t, reader)

	waitFor(t, "the vnode generation to start", func() bool { return len(pm.startedGenerations()) == 1 })
	b.add(epoch, ids("placeholder"))
	err := wait()
	if !errors.Is(err, ErrTableMigratedToTablets) || !strings.Contains(err.Error(), "ks.b") {
		t.Fatalf("Run error = %v, want %v naming ks.b", err, ErrTableMigratedToTablets)
	}
	if started := pm.startedGenerations(); len(started) != 1 {
		t.Fatalf("started generations %v, want only %v", started, g1)
	}
	for _, e := range log.snapshot() {
		if e.kind == "create" && e.stream == "placeholder" {
			t.Fatal("read the placeholder stream")
		}
	}
}
