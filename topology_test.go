package scyllacdc

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/gocql/gocql"
)

var testBase = time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)

// The generation fetcher with its rounds driven by the test.
func newSteppedFetcher(source generationSource, start time.Time) *generationFetcher {
	gf := newTestGenerationFetcher(time.Hour, time.Hour, source)
	gf.lastTime = start
	gf.generationCh = make(chan *generation, 64)
	return gf
}

// fetchRound runs one round of the fetcher and returns what it pushed.
func fetchRound(gf *generationFetcher) (pushed []*generation, failed bool) {
	failed = gf.tryFetchGenerations()
	for {
		select {
		case gen := <-gf.generationCh:
			pushed = append(pushed, gen)
		default:
			return pushed, failed
		}
	}
}

func mustFetch(t *testing.T, gf *generationFetcher) []*generation {
	t.Helper()
	pushed, failed := fetchRound(gf)
	if failed {
		t.Fatal("fetch round failed")
	}
	return pushed
}

func wantPushed(t *testing.T, got []*generation, want ...time.Time) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("pushed %v, want %v", startTimes(got), want)
	}
	for i := range want {
		if !got[i].startTime.Equal(want[i]) {
			t.Fatalf("pushed %v, want %v", startTimes(got), want)
		}
	}
}

func startTimes(gens []*generation) []time.Time {
	times := make([]time.Time, 0, len(gens))
	for _, gen := range gens {
		times = append(times, gen.startTime)
	}
	return times
}

func TestGenerationFetcherPushesFirstGenerationAfterEmptyFetch(t *testing.T) {
	start := testBase
	var times []time.Time
	source := &mockGenerationSource{getTimesFn: func(gocql.Consistency) ([]time.Time, error) {
		return times, nil
	}}
	gf := newSteppedFetcher(source, start)

	wantPushed(t, mustFetch(t, gf))

	inForce := start.Add(-10 * time.Minute)
	next := start.Add(10 * time.Minute)
	times = []time.Time{inForce, next}
	wantPushed(t, mustFetch(t, gf), inForce, next)
}

func TestGenerationFetcherStopsOnFatalSourceError(t *testing.T) {
	stop := errors.New("cannot go on")
	calls := 0
	source := &mockGenerationSource{getTimesFn: func(gocql.Consistency) ([]time.Time, error) {
		calls++
		return nil, &fatalSourceError{stop}
	}}
	gf := newTestGenerationFetcher(time.Millisecond, time.Millisecond, source)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := gf.Run(ctx); !errors.Is(err, stop) {
		t.Fatalf("Run error = %v, want %v", err, stop)
	}
	if calls != 1 {
		t.Fatalf("fetched the generation times %d times", calls)
	}
}
