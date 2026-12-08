package scyllacdc

import (
	"context"
	"errors"
	"strings"
	"sync/atomic"
	"time"

	"github.com/gocql/gocql"
	"golang.org/x/sync/errgroup"
)

// ReaderConfig defines parameters used for creation of the CDC Reader object.
type ReaderConfig struct {
	// An active gocql session to the cluster.
	Session *gocql.Session

	// Names of the tables for which to read changes. This should be the name
	// of the base table, not the cdc log table.
	// Can be prefixed with keyspace name.
	TableNames []string

	// Consistency to use when querying CDC log.
	// If not specified, LOCAL_QUORUM consistency will be used.
	Consistency gocql.Consistency

	// Creates ChangeProcessors, which process information fetched from the CDC log.
	// A callback which processes information fetched from the CDC log.
	ChangeConsumerFactory ChangeConsumerFactory

	// An object which allows the reader to read and write information about
	// current progress.
	ProgressManager ProgressManager

	// A logger. If set, it will receive log messages useful for debugging of the library.
	Logger Logger

	// Advanced parameters.
	Advanced AdvancedReaderConfig
}

func (rc *ReaderConfig) validate() error {
	if len(rc.TableNames) == 0 {
		return errors.New("no table names specified to read from")
	}
	if rc.ChangeConsumerFactory == nil {
		return errors.New("no change consumer factory specified")
	}

	return nil
}

func (rc *ReaderConfig) setDefaults() {
	if rc.Consistency == 0 {
		// Consistency 0 is ANY. It doesn't make sense
		// to use it for reading, so default to LOCAL_QUORUM instead
		rc.Consistency = gocql.LocalQuorum
	}
	if rc.ProgressManager == nil {
		rc.ProgressManager = noProgressManager{}
	}
	if rc.Logger == nil {
		rc.Logger = noLogger{}
	}
	rc.Advanced.setDefaults()
}

// AdvancedReaderConfig contains advanced parameters that control behavior
// of the CDC Reader. It is not recommended to change them unless really
// necessary. They have carefully selected default values that should work for
// most cases. Changing these parameters need to be done carefully.
type AdvancedReaderConfig struct {
	// ConfidenceWindowSize limits CDC queries to timestamps older than the
	// reader's current time minus this duration. The reader advances progress
	// through a queried window after processing it. The default is 30 seconds.
	//
	// Due to the eventually consistent nature of Scylla, newer writes may
	// appear in CDC log earlier than some older writes. This can cause the
	// Reader to skip the older write if it advances too soon. Choose a value
	// longer than the effective write timeout for the original CDC-enabled
	// table, including service-level and CQL USING TIMEOUT overrides. ScyllaDB's
	// default write_request_timeout_in_ms is 2 seconds. Allow additional margin
	// for clock skew between the reader and the host assigning write timestamps
	// (the application or a ScyllaDB node), and for late replica writes. If a
	// write uses an explicit timestamp, the window must also exceed how far
	// back that timestamp can be from the reader's current time; older CDC
	// entries may be skipped entirely. The write timeout helps bound visibility
	// only when write and reader consistency levels overlap in the reader's DC
	// (W + R > RF). Writes acknowledged at CL ONE/ANY or in another DC may
	// become visible much later through hint replay. Shortening this window
	// may reduce latency but increases the risk of missing late entries;
	// QueryTimeWindowSize and post-query delays affect latency separately.
	//
	// If left as 0, the default is used.
	ConfidenceWindowSize time.Duration

	// The library uses select statements to fetch changes from CDC Log tables.
	// Each select fetches changes from a single table and fetches only changes
	// from a limited set of CDC streams. If such select returns one or more
	// changes then next select to this table and set of CDC streams will be
	// issued after a delay. This parameter specifies the length of the delay.
	//
	// If the parameter is left as 0, the library will automatically adjust
	// the length of the delay.
	PostNonEmptyQueryDelay time.Duration

	// The library uses select statements to fetch changes from CDC Log tables.
	// Each select fetches changes from a single table and fetches only changes
	// from a limited set of CDC streams. If such select returns no changes then
	// next select to this table and set of CDC streams will be issued after
	// a delay. This parameter specifies the length of the delay.
	//
	// If the parameter is left as 0, the library will automatically adjust
	// the length of the delay.
	PostEmptyQueryDelay time.Duration

	// If the library tries to read from the CDC log and the read operation
	// fails, it will wait some time before attempting to read again. This
	// parameter specifies the initial length of the delay. On consecutive
	// failures, the delay increases exponentially up to MaxPostFailedQueryDelay.
	//
	// If the parameter is left as 0, the library will automatically adjust
	// the length of the delay.
	PostFailedQueryDelay time.Duration

	// MaxPostFailedQueryDelay defines the upper bound for the exponential
	// backoff delay after consecutive failed queries. The delay starts at
	// PostFailedQueryDelay and doubles on each consecutive failure, up to
	// this maximum.
	//
	// If the parameter is left as 0, the library will automatically choose
	// a default maximum delay.
	MaxPostFailedQueryDelay time.Duration

	// Changes are queried using select statements with restriction on the time
	// those changes appeared. The restriction is bounding the time from both
	// lower and upper bounds. This parameter defines the width of the time
	// window used for the restriction.
	//
	// If the parameter is left as 0, the library will automatically adjust
	// the size of the restriction window.
	QueryTimeWindowSize time.Duration

	// When the library starts for the first time it has to start consuming
	// changes from some point in time. This parameter defines how far in the
	// past it needs to look. If the value of the parameter is set to an hour,
	// then the library will only read historical changes that are no older than
	// an hour.
	//
	// Note of caution: data in CDC Log table is automatically deleted so
	// setting this parameter to something bigger than TTL used on CDC Log won’t
	// cause changes older than this TTL to appear.
	//
	// If the parameter is left as 0, the library will automatically adjust
	// the size of the restriction window.
	ChangeAgeLimit time.Duration

	// PostGenerationFetchDelay defines the base polling interval for
	// fetching new CDC generations from the cluster. On consecutive
	// failures, this interval increases exponentially up to
	// MaxPostGenerationFetchDelay.
	//
	// If the parameter is left as 0, the default value of 15 seconds is used.
	PostGenerationFetchDelay time.Duration

	// MaxPostGenerationFetchDelay defines the upper bound for the
	// exponential backoff when polling for new CDC generations fails
	// consecutively.
	//
	// If the parameter is left as 0, the default value of 5 minutes is used.
	MaxPostGenerationFetchDelay time.Duration

	// TableMissingRetryLimit defines the maximum number of consecutive
	// poll iterations that can fail with a "table missing" error before
	// the reader gives up and returns an error. This is useful during
	// rolling schema changes where the table may temporarily appear
	// missing.
	//
	// If the parameter is left as 0, the default value of 30 is used.
	// Setting it to 0 is not possible; use 1 to effectively disable retries.
	TableMissingRetryLimit int
}

func (arc *AdvancedReaderConfig) setDefaults() {
	setIfZero := func(p *time.Duration, v time.Duration) {
		if *p == 0 {
			*p = v
		}
	}
	setIfZero(&arc.ConfidenceWindowSize, 30*time.Second)

	setIfZero(&arc.PostNonEmptyQueryDelay, 10*time.Second)
	setIfZero(&arc.PostEmptyQueryDelay, 30*time.Second)
	setIfZero(&arc.PostFailedQueryDelay, 1*time.Second)
	setIfZero(&arc.MaxPostFailedQueryDelay, 30*time.Second)

	setIfZero(&arc.QueryTimeWindowSize, 30*time.Second)
	setIfZero(&arc.ChangeAgeLimit, 1*time.Minute)

	setIfZero(&arc.PostGenerationFetchDelay, 15*time.Second)
	setIfZero(&arc.MaxPostGenerationFetchDelay, 5*time.Minute)

	if arc.TableMissingRetryLimit == 0 {
		arc.TableMissingRetryLimit = 30
	}
}

// Copy makes a shallow copy of the ReaderConfig.
func (rc *ReaderConfig) Copy() *ReaderConfig {
	newRC := &ReaderConfig{}
	*newRC = *rc
	return newRC
}

const (
	cdcTableSuffix string = "_scylla_cdc_log"
)

// Reader reads changes from CDC logs of the specified tables.
type Reader struct {
	config     *ReaderConfig
	genFetcher *generationFetcher
	readFrom   time.Time
	stoppedCh  chan struct{}
	stopTime   atomic.Value

	// Override database access in tests of generation switching.
	fetchTTLFunc   func(*gocql.Session, string, string) (int64, error)
	queryRangeFunc func(gocql.UUID, gocql.UUID) (cdcIterator, error)
}

// NewReader creates a new CDC reader using the specified configuration.
func NewReader(ctx context.Context, config *ReaderConfig) (*Reader, error) {
	config = config.Copy()

	config.setDefaults()
	if err := config.validate(); err != nil {
		return nil, err
	}

	readFrom, err := determineStartTimestamp(ctx, config)
	if err != nil {
		return nil, err
	}

	genFetcher, err := newGenerationFetcher(
		config.Session,
		readFrom,
		config.Logger,
		config.TableNames,
		config.Advanced.PostGenerationFetchDelay,
		config.Advanced.MaxPostGenerationFetchDelay,
	)
	if err != nil {
		return nil, err
	}

	reader := &Reader{
		config:     config,
		genFetcher: genFetcher,
		readFrom:   readFrom,
		stoppedCh:  make(chan struct{}),
	}
	return reader, nil
}

func determineStartTimestamp(ctx context.Context, config *ReaderConfig) (time.Time, error) {
	mostRecentGeneration, err := config.ProgressManager.GetCurrentGeneration(ctx)
	if err != nil {
		return time.Time{}, err
	}
	if mostRecentGeneration.IsZero() {
		config.Logger.Printf("no information about the last generation was found")
	} else {
		config.Logger.Printf("last saved progress was at generation %v", mostRecentGeneration)
	}

	var applicationStartTime time.Time
	if withStartTime, ok := config.ProgressManager.(ProgressManagerWithStartTime); ok {
		applicationStartTime, err = withStartTime.GetApplicationReadStartTime(ctx)
		if err != nil {
			return time.Time{}, err
		}
		if applicationStartTime.IsZero() {
			config.Logger.Printf("no information about the application start time was found")
		} else {
			config.Logger.Printf("application started reading from time point %v", applicationStartTime)
		}
	}

	// Choose the maximum of those two
	readFrom := mostRecentGeneration
	if readFrom.Before(applicationStartTime) {
		readFrom = applicationStartTime
	}

	// If the timestamp is still zero, calculate the start time based on ChangeAgeLimit
	if readFrom.IsZero() {
		config.Logger.Printf("neither last generation nor application start time is available, will use ChangeAgeLimit")
		readFrom = time.Now().Add(-config.Advanced.ChangeAgeLimit)

		// Need to save this timestamp, if the ProgressManager supports that
		if withStartTime, ok := config.ProgressManager.(ProgressManagerWithStartTime); ok {
			if err := withStartTime.SaveApplicationReadStartTime(ctx, readFrom); err != nil {
				return time.Time{}, err
			}
		}
	}

	config.Logger.Printf("the application will start reading from %v or later (depending on per-stream saved progress)", readFrom)
	return readFrom, nil
}

// Run runs the CDC reader. This call is blocking and returns after an error occurs, or the reader
// is stopped gracefully.
func (r *Reader) Run(ctx context.Context) error {
	l := r.config.Logger

	runErrG, runCtx := errgroup.WithContext(ctx)

	runErrG.Go(func() error {
		select {
		case <-runCtx.Done():
			return runCtx.Err()
		case <-r.stoppedCh:
		}
		r.genFetcher.Stop()
		return nil
	})
	runErrG.Go(func() error {
		return r.genFetcher.Run(runCtx)
	})
	runErrG.Go(func() error {
		gen, err := r.genFetcher.Get(runCtx)
		if gen == nil {
			return err
		}

		if r.readFrom.Before(gen.startTime) || gen.fromStart {
			r.readFrom = gen.startTime
		}

		for {
			l.Printf("starting reading generation %v from timestamp %v", gen.startTime, r.readFrom)

			if err := r.config.ProgressManager.StartGeneration(ctx, gen.startTime); err != nil {
				return err
			}

			// Start batch readers for this generation
			// Use pre-grouped streams from generation fetcher
			split := gen.streams
			totalStreams := 0
			for _, group := range split {
				totalStreams += len(group)
			}

			l.Printf("grouped %d streams into %d batches", totalStreams, len(split))

			genErrG, genCtx := errgroup.WithContext(runCtx)

			readers := make([]*streamBatchReader, 0, len(split)*len(r.config.TableNames))
			for _, fullTableName := range r.config.TableNames {
				// TODO: This is ugly?
				splitName := strings.SplitN(fullTableName, ".", 2)
				keyspaceName := splitName[0]
				tableName := splitName[1]

				// Fetch the current table's TTL
				startTime := r.readFrom
				fetchTTL := fetchScyllaCDCExtensionTTL
				if r.fetchTTLFunc != nil {
					fetchTTL = r.fetchTTLFunc
				}
				ttl, err := fetchTTL(r.config.Session, keyspaceName, tableName)
				if err == nil {
					if ttl != 0 {
						l.Printf("the TTL for %s.%s is %d seconds", keyspaceName, tableName, ttl)
						ttlBound := time.Now().Add(-time.Duration(ttl) * time.Second)
						if startTime.Before(ttlBound) {
							startTime = ttlBound
						}
					} else {
						l.Printf("the table %s.%s has not TTL set", keyspaceName, tableName)
					}
				} else {
					l.Printf("failed to fetch TTL for table %s.%s, assuming no TTL; error: %s", keyspaceName, tableName, err)
				}

				for _, group := range split {
					batch := newStreamBatchReader(
						r.config,
						gen.startTime,
						group,
						keyspaceName,
						tableName,
						gocql.MinTimeUUID(startTime),
					)
					batch.queryRangeFunc = r.queryRangeFunc
					readers = append(readers, batch)
				}
			}

			sleepAmount := r.config.Advanced.PostNonEmptyQueryDelay / time.Duration(len(readers))
			for i := range readers {
				reader := readers[i]
				select {
				case <-ctx.Done():
					return ctx.Err()
				case <-time.After(sleepAmount):
				}
				genErrG.Go(func() error {
					return reader.run(genCtx)
				})
			}

			var nextGen *generation
			genErrG.Go(func() error {
				var err error
				nextGen, err = r.genFetcher.Get(genCtx)
				if err != nil {
					return err
				}
				for _, reader := range readers {
					if nextGen == nil {
						// The reader was stopped
						stopAt, _ := r.stopTime.Load().(time.Time)
						if stopAt.IsZero() {
							reader.stopNow()
						} else {
							reader.close(gocql.MaxTimeUUID(stopAt))
							r.readFrom = stopAt
						}
					} else {
						reader.closeForNextGeneration(gocql.MinTimeUUID(nextGen.startTime))
						r.readFrom = nextGen.startTime
					}
				}
				return nil
			})

			if err := genErrG.Wait(); err != nil {
				return err
			}
			l.Printf("stopped reading from generation %v", gen.startTime)
			if nextGen == nil {
				break
			}
			gen = nextGen
		}

		return nil
	})

	return runErrG.Wait()
}

// Stop tells the reader to stop as soon as possible. There is no guarantee
// related to how much data will be processed in each stream when the reader
// stops. If you want to e.g. make sure that all cdc log data with timestamps
// up to the current moment was processed, use (*Reader).StopAt(time.Now()).
// This function does not wait until the reader stops.
func (r *Reader) Stop() {
	close(r.stoppedCh)
}

// StopAt tells the reader to stop reading changes after reaching given timestamp.
// Does not guarantee that the reader won't read any changes after the timestamp,
// but the reader will stop after all tables and streams are advanced to or past
// the timestamp.
// This function does not wait until the reader stops.
func (r *Reader) StopAt(at time.Time) {
	r.stopTime.Store(at)
	close(r.stoppedCh)
}
