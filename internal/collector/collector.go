package collector

import (
	"context"
	"sync"
	"time"

	ttlcache "github.com/jellydator/ttlcache/v3"
	"github.com/prometheus/client_golang/prometheus"
)

type DagsterCollector struct {
	client dagsterClient

	activeRunsDescs
	completedRunsDescs
	scrapeHealthDescs
	codeLocationsDescs
	concurrencyBacklogDescs
	schedulesDescs
	sensorsDescs
	daemonHealthDescs
	agentsDescs
	assetStatusDescs
	assetChecksDescs
	backfillsDescs
	assetMetadataDescs
	opPoolDescs
	jobTagsDescs
	jobAutomationDescs

	mutex                 sync.Mutex
	activeRunAggregates   map[ActiveRunKey]activeRunAggregate
	concurrencyKeyBacklog map[string]int
	scheduleStatus        map[ScheduleKey]string
	scheduleTickStatus    map[ScheduleKey]scheduleTickEntry
	scheduleDue           map[ScheduleKey]float64
	sensorStatus          map[SensorKey]string
	sensorTickStatus      map[SensorKey]sensorTickEntry
	processedRuns         *ttlcache.Cache[string, struct{}]
	// assetStaleStatusDisabled is set by DisableAssetStaleStatus.
	assetStaleStatusDisabled bool
	// completedRunsDisabled is set by DisableCompletedRuns.
	completedRunsDisabled bool
	lookbackWindow        time.Duration
	knownJobs             map[JobKey]struct{}
	jobAbsenceStreak      map[JobKey]int
	lastRunStatus         map[JobKey]lastRunEntry
	lastSuccessTime       map[JobKey]float64
	// jobRepositories is each roster job's repository name, for seedLastRuns;
	// seededJobs holds the jobs it has already read.
	jobRepositories map[JobKey]string
	seededJobs      map[JobKey]struct{}
	// seedSkippedJobs are the jobs Dagster answered 500 for while others were
	// read, so each is asked for on its own and the log says so once.
	seedSkippedJobs         map[JobKey]struct{}
	trackedCompletedRunKeys map[JobKey]struct{}
	lastSeenUpdateTime      float64
	runsPageSize            int
	scrapeResults           map[string]scrapeResult
	codeLocationLoadError   map[string]bool
	daemonHealth            map[string]daemonHealthEntry
	agents                  *agentsSummary
	assetStatus             map[string]assetStatusEntry
	assetChecks             []assetCheckEntry
	backfills               *backfillsSummary
	// assetMetadataValues is set by SetAssetMetadataValues and never changes
	// after that. assetMetadata holds what the last scrape read.
	assetMetadataValues map[string][]string
	assetMetadata       []assetMetadataEntry
	// assetMetadataMissing is what the last scrape found no value for, and
	// why, so that it is logged once.
	assetMetadataMissing map[string]string
	opPoolConcurrency    map[string]opPoolConcurrencyEntry
	// runQueueMaxConcurrentRuns is nil when Dagster reported no run queue
	// config, so the gauge is absent rather than a misleading 0.
	runQueueMaxConcurrentRuns *int
	// autoMaterializePaused is nil until the first successful read, so the
	// gauge is absent rather than a misleading 0 (not paused).
	autoMaterializePaused *bool
	// jobTagKeys is set by SetJobTagLabels and never changes after that.
	// jobTags holds each job's values for those keys, in the same order.
	jobTagKeys    []string
	jobTags       map[JobKey][]string
	jobAutomation map[JobKey]bool
	// runsUpdatedAfterSafetyMargin is subtracted from the last-seen
	// updateTime watermark before it's used as the next scrape's
	// updatedAfter. A run's updateTime can be set slightly before its write
	// is actually committed and visible to us, so advancing the watermark
	// to the exact max we've observed risks permanently skipping a run
	// whose commit was delayed past that point. Re-fetching this small
	// overlap window each time is cheap and harmless: processedRuns and
	// lastRunStatus's newest-wins comparison already make reprocessing an
	// already-seen run a no-op.
	runsUpdatedAfterSafetyMargin time.Duration
	// codeLocationLoadErrorMessage holds the load-error message of each
	// currently failing code location, so CollectCodeLocationStatus only
	// logs the stack trace when a location starts failing or its error
	// message changes, not on every scrape.
	codeLocationLoadErrorMessage map[string]string
}

func newDagsterCache(ctx context.Context, cacheTTL time.Duration) *ttlcache.Cache[string, struct{}] {
	cache := ttlcache.New(
		ttlcache.WithTTL[string, struct{}](cacheTTL),
	)

	go cache.Start()

	go func() {
		<-ctx.Done()
		cache.Stop()
	}()

	return cache
}

// Options is what a DagsterCollector is built from. They are named, not
// positional, because LookbackWindow and CacheTTL are both a time.Duration:
// swapped, the code compiles and completed runs are counted twice or missed
// (#294).
type Options struct {
	Endpoint                     string
	Token                        string
	LookbackWindow               time.Duration
	CacheTTL                     time.Duration
	RunsPageSize                 int
	RunsUpdatedAfterSafetyMargin time.Duration
}

func NewDagsterCollector(ctx context.Context, opts Options) *DagsterCollector {
	cache := newDagsterCache(ctx, opts.CacheTTL)
	return &DagsterCollector{
		client:                       dagsterClient{endpoint: opts.Endpoint, token: opts.Token},
		activeRunsDescs:              newActiveRunsDescs(),
		completedRunsDescs:           newCompletedRunsDescs(),
		scrapeHealthDescs:            newScrapeHealthDescs(),
		codeLocationsDescs:           newCodeLocationsDescs(),
		concurrencyBacklogDescs:      newConcurrencyBacklogDescs(),
		schedulesDescs:               newSchedulesDescs(),
		sensorsDescs:                 newSensorsDescs(),
		daemonHealthDescs:            newDaemonHealthDescs(),
		agentsDescs:                  newAgentsDescs(),
		assetStatusDescs:             newAssetStatusDescs(),
		assetChecksDescs:             newAssetChecksDescs(),
		backfillsDescs:               newBackfillsDescs(),
		assetMetadataDescs:           newAssetMetadataDescs(),
		opPoolDescs:                  newOpPoolDescs(),
		jobTagsDescs:                 newJobTagsDescs(),
		jobAutomationDescs:           newJobAutomationDescs(),
		processedRuns:                cache,
		lookbackWindow:               opts.LookbackWindow,
		jobAbsenceStreak:             make(map[JobKey]int),
		lastRunStatus:                make(map[JobKey]lastRunEntry),
		lastSuccessTime:              make(map[JobKey]float64),
		seededJobs:                   make(map[JobKey]struct{}),
		seedSkippedJobs:              make(map[JobKey]struct{}),
		trackedCompletedRunKeys:      make(map[JobKey]struct{}),
		runsPageSize:                 opts.RunsPageSize,
		runsUpdatedAfterSafetyMargin: opts.RunsUpdatedAfterSafetyMargin,
		scrapeResults:                make(map[string]scrapeResult),
	}
}

// DisableAssetStaleStatus stops the asset_status collector from asking for
// assetNodes.staleStatus, and so from exporting dagster_asset_stale_status.
// Dagster resolves it one asset at a time, which dominates asset_status on a
// deployment with thousands of assets (issue #140).
func (c *DagsterCollector) DisableAssetStaleStatus() {
	c.assetStaleStatusDisabled = true
}

// DisableCompletedRuns tells the definitions roster that the completed_runs
// collector is turned off, so it stops seeding dagster_completed_runs_total at
// 0 for every job. Without this the counter would read 0 for every job and
// status, which looks like "no failed runs" rather than "not collected".
func (c *DagsterCollector) DisableCompletedRuns() {
	c.completedRunsDisabled = true
}

// EnableGraphQLTimingLog makes every GraphQL call log its operation name,
// duration and response size. Off by default: it adds a log line per call.
func (c *DagsterCollector) EnableGraphQLTimingLog() {
	c.client.debug = true
}

func (c *DagsterCollector) Describe(ch chan<- *prometheus.Desc) {
	c.activeRunsDescs.describe(ch)
	c.completedRunsDescs.describe(ch)
	c.scrapeHealthDescs.describe(ch)
	c.codeLocationsDescs.describe(ch)
	c.concurrencyBacklogDescs.describe(ch)
	c.schedulesDescs.describe(ch)
	c.sensorsDescs.describe(ch)
	c.daemonHealthDescs.describe(ch)
	c.agentsDescs.describe(ch)
	c.assetStatusDescs.describe(ch)
	c.assetChecksDescs.describe(ch)
	c.backfillsDescs.describe(ch)
	c.assetMetadataDescs.describe(ch)
	c.opPoolDescs.describe(ch)
	c.jobTagsDescs.describe(ch)
	c.jobAutomationDescs.describe(ch)
	graphQLRequestDuration.Describe(ch)
	graphQLRequestErrors.Describe(ch)
}

func (c *DagsterCollector) Collect(ch chan<- prometheus.Metric) {
	reflectActiveRuns(c, ch)
	reflectLastRun(c, ch)
	reflectScrapeHealth(c, ch)
	reflectCodeLocationStatus(c, ch)
	reflectConcurrencyKeyBacklog(c, ch)
	reflectScheduleStatus(c, ch)
	reflectScheduleTickStatus(c, ch)
	reflectScheduleDue(c, ch)
	reflectSensorStatus(c, ch)
	reflectSensorTickStatus(c, ch)
	reflectDaemonHealth(c, ch)
	reflectAgents(c, ch)
	reflectAssetStatus(c, ch)
	reflectAssetChecks(c, ch)
	reflectBackfills(c, ch)
	reflectAssetMetadata(c, ch)
	reflectOpPoolConcurrency(c, ch)
	reflectRunQueueMaxConcurrentRuns(c, ch)
	reflectAutoMaterializePaused(c, ch)
	reflectJobTags(c, ch)
	reflectJobAutomation(c, ch)
	c.completedRunsCounter.Collect(ch)
	c.runDuration.Collect(ch)
	c.runStartLatency.Collect(ch)
	c.scrapeErrorsCounter.Collect(ch)
	graphQLRequestDuration.Collect(ch)
	graphQLRequestErrors.Collect(ch)
}
