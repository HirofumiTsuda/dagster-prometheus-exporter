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

	activeRunsDesc                        *prometheus.Desc
	completedRunsCounter                  *prometheus.CounterVec
	lastRunStatusDesc                     *prometheus.Desc
	scrapeDurationDesc                    *prometheus.Desc
	lastScrapeSuccessDesc                 *prometheus.Desc
	scrapeErrorsCounter                   *prometheus.CounterVec
	codeLocationLoadErrorDesc             *prometheus.Desc
	lastRunDurationDesc                   *prometheus.Desc
	lastRunEndTimestampDesc               *prometheus.Desc
	lastSuccessTimestampDesc              *prometheus.Desc
	activeRunDurationDesc                 *prometheus.Desc
	concurrencyKeyBacklogDesc             *prometheus.Desc
	scheduleStatusDesc                    *prometheus.Desc
	scheduleTickStatusDesc                *prometheus.Desc
	scheduleTickTimestampDesc             *prometheus.Desc
	sensorStatusDesc                      *prometheus.Desc
	sensorTickStatusDesc                  *prometheus.Desc
	sensorTickTimestampDesc               *prometheus.Desc
	daemonHealthyDesc                     *prometheus.Desc
	agentsDesc                            *prometheus.Desc
	agentLastHeartbeatDesc                *prometheus.Desc
	daemonLastHeartbeatDesc               *prometheus.Desc
	assetStaleStatusDesc                  *prometheus.Desc
	assetLastMaterializationStatusDesc    *prometheus.Desc
	assetLastMaterializationTimestampDesc *prometheus.Desc
	assetCheckStatusDesc                  *prometheus.Desc
	backfillsDesc                         *prometheus.Desc
	assetMetadataValueDesc                *prometheus.Desc
	assetMetadataTimestampDesc            *prometheus.Desc
	backfillOldestActiveDesc              *prometheus.Desc
	opPoolActiveSlotsDesc                 *prometheus.Desc
	opPoolAssignedStepsDesc               *prometheus.Desc
	opPoolPendingStepsDesc                *prometheus.Desc
	opPoolLimitDesc                       *prometheus.Desc
	runQueueMaxConcurrentRunsDesc         *prometheus.Desc
	autoMaterializePausedDesc             *prometheus.Desc
	jobTagsDesc                           *prometheus.Desc
	jobAutomationDesc                     *prometheus.Desc

	mutex                 sync.Mutex
	activeRunAggregates   map[ActiveRunKey]activeRunAggregate
	concurrencyKeyBacklog map[string]int
	scheduleStatus        map[ScheduleKey]string
	scheduleTickStatus    map[ScheduleKey]scheduleTickEntry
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
	opPoolConcurrency   map[string]opPoolConcurrencyEntry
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
		client: dagsterClient{endpoint: opts.Endpoint, token: opts.Token},
		activeRunsDesc: prometheus.NewDesc(
			"dagster_active_runs",
			"Number of active runs with each status in Dagster",
			[]string{"job_name", "location", "status"},
			nil,
		),
		completedRunsCounter: prometheus.NewCounterVec(
			prometheus.CounterOpts{
				Name: "dagster_completed_runs_total",
				Help: "Total number of Dagster runs by status and job name",
			},
			[]string{"job_name", "location", "status"},
		),
		lastRunStatusDesc: prometheus.NewDesc(
			"dagster_last_run_info",
			"Status of the most recently completed run for a job (value is always 1; status is carried in the status label)",
			[]string{"job_name", "location", "status"},
			nil,
		),
		scrapeDurationDesc: prometheus.NewDesc(
			"dagster_exporter_scrape_duration_seconds",
			"Duration of the most recent scrape, per collector",
			[]string{"collector"},
			nil,
		),
		lastScrapeSuccessDesc: prometheus.NewDesc(
			"dagster_exporter_last_scrape_success",
			"Whether the most recent scrape succeeded (1) or failed (0), per collector",
			[]string{"collector"},
			nil,
		),
		scrapeErrorsCounter: prometheus.NewCounterVec(
			prometheus.CounterOpts{
				Name: "dagster_exporter_scrape_errors_total",
				Help: "Total number of failed scrapes, per collector",
			},
			[]string{"collector"},
		),
		codeLocationLoadErrorDesc: prometheus.NewDesc(
			"dagster_code_location_load_error",
			"Whether the code location most recently failed to load (1) or loaded successfully (0)",
			[]string{"location"},
			nil,
		),
		lastRunDurationDesc: prometheus.NewDesc(
			"dagster_last_run_duration_seconds",
			"Duration of the most recently completed run for a job (endTime - creationTime)",
			[]string{"job_name", "location", "status"},
			nil,
		),
		lastRunEndTimestampDesc: prometheus.NewDesc(
			"dagster_last_run_end_timestamp_seconds",
			"Unix timestamp (endTime) of the most recently completed run for a job, the same run as dagster_last_run_info. Exported as a timestamp rather than an age so staleness is computed at query time (time() - metric), not frozen at scrape time",
			[]string{"job_name", "location", "status"},
			nil,
		),
		lastSuccessTimestampDesc: prometheus.NewDesc(
			"dagster_last_success_timestamp_seconds",
			"Unix timestamp (endTime) of a job's most recent successful run, regardless of what ran after it. Absent until the exporter has seen one (see docs/metrics.md). Exported as a timestamp rather than an age so staleness is computed at query time (time() - metric), not frozen at scrape time",
			[]string{"job_name", "location"},
			nil,
		),
		activeRunDurationDesc: prometheus.NewDesc(
			"dagster_active_run_duration_seconds",
			"Elapsed time (now - updateTime) of the longest-waiting/longest-running active run per job and status; 0 if there are no active runs in that group",
			[]string{"job_name", "location", "status"},
			nil,
		),
		concurrencyKeyBacklogDesc: prometheus.NewDesc(
			"dagster_run_queue_concurrency_key_backlog",
			"Number of runs currently QUEUED because of a tag-based run-queue concurrency limit, per concurrency_key",
			[]string{"concurrency_key"},
			nil,
		),
		scheduleStatusDesc: prometheus.NewDesc(
			"dagster_schedule_status",
			"Whether a schedule is currently turned on (value is always 1; status is carried in the status label, one of running/stopped)",
			[]string{"schedule_name", "location", "status"},
			nil,
		),
		scheduleTickStatusDesc: prometheus.NewDesc(
			"dagster_schedule_last_tick_status",
			"Status of a schedule's most recent tick (value is always 1; status is carried in the status label, one of started/skipped/success/failure)",
			[]string{"schedule_name", "location", "status"},
			nil,
		),
		scheduleTickTimestampDesc: prometheus.NewDesc(
			"dagster_schedule_last_tick_timestamp_seconds",
			"Unix timestamp of a schedule's most recent tick. Exported as a timestamp rather than an age so staleness is computed at query time (time() - metric), not frozen at scrape time",
			[]string{"schedule_name", "location"},
			nil,
		),
		sensorStatusDesc: prometheus.NewDesc(
			"dagster_sensor_status",
			"Whether a sensor is currently turned on (value is always 1; status is carried in the status label, one of running/stopped)",
			[]string{"sensor_name", "location", "status"},
			nil,
		),
		sensorTickStatusDesc: prometheus.NewDesc(
			"dagster_sensor_last_tick_status",
			"Status of a sensor's most recent tick (value is always 1; status is carried in the status label, one of started/skipped/success/failure)",
			[]string{"sensor_name", "location", "status"},
			nil,
		),
		sensorTickTimestampDesc: prometheus.NewDesc(
			"dagster_sensor_last_tick_timestamp_seconds",
			"Unix timestamp of a sensor's most recent tick. Exported as a timestamp rather than an age so staleness is computed at query time (time() - metric), not frozen at scrape time",
			[]string{"sensor_name", "location"},
			nil,
		),
		daemonHealthyDesc: prometheus.NewDesc(
			"dagster_daemon_healthy",
			"Whether a Dagster daemon is currently healthy (1) or not (0). required=false means the instance isn't configured to run it, so it being unhealthy is expected rather than an incident",
			[]string{"daemon_type", "required"},
			nil,
		),
		daemonLastHeartbeatDesc: prometheus.NewDesc(
			"dagster_daemon_last_heartbeat_timestamp_seconds",
			"Unix timestamp of a daemon's most recent heartbeat. Absent for a daemon that has never reported one. Exported as a timestamp rather than an age so staleness is computed at query time (time() - metric), not frozen at scrape time",
			[]string{"daemon_type"},
			nil,
		),
		agentsDesc: prometheus.NewDesc(
			"dagster_agents",
			"Number of Dagster+ agents by status (running or not_running). Both statuses are always present once the agents have been read, so running == 0 can alert even when no agent is registered. Only exported when DAGSTER_CLOUD_API_TOKEN is set",
			[]string{"status"},
			nil,
		),
		agentLastHeartbeatDesc: prometheus.NewDesc(
			"dagster_agent_last_heartbeat_timestamp_seconds",
			"Unix timestamp of the most recent heartbeat of any Dagster+ agent. Absent when no agent has reported one. Exported as a timestamp rather than an age so staleness is computed at query time (time() - metric), not frozen at scrape time",
			nil,
			nil,
		),
		assetStaleStatusDesc: prometheus.NewDesc(
			"dagster_asset_stale_status",
			"Whether an asset's data is missing, stale, or fresh (value is always 1; status is carried in the status label, one of missing/stale/fresh). Absent for an asset Dagster reports no computable stale status for, and for a partitioned asset (Dagster only computes it per partition)",
			[]string{"asset_key", "status"},
			nil,
		),
		assetLastMaterializationStatusDesc: prometheus.NewDesc(
			"dagster_asset_last_materialization_status",
			"Status of an asset's most recent materializing run (value is always 1; status is carried in the status label). Absent for an asset that has never had a run — unlike stale status, this is derived from the run itself rather than assetMaterializations, so a run that fails before producing a materialization still shows up here (see docs/metrics.md)",
			[]string{"asset_key", "status"},
			nil,
		),
		assetLastMaterializationTimestampDesc: prometheus.NewDesc(
			"dagster_asset_last_materialization_timestamp_seconds",
			"Unix timestamp (endTime) of an asset's most recent materializing run, regardless of whether it succeeded. Absent for an asset that has never had a run -- the same run this comes from also drives the last-materialization status metric. Exported as a timestamp rather than an age so staleness is computed at query time (time() - metric), not frozen at scrape time",
			[]string{"asset_key"},
			nil,
		),
		assetCheckStatusDesc: prometheus.NewDesc(
			"dagster_asset_check_status",
			"Outcome of an asset check's latest execution for the asset's latest materialization (value is always 1; status is one of succeeded/failed/execution_failed/in_progress/skipped, severity one of error/warn, empty when the check could not run). failed means the check ran and the data is bad; execution_failed means it could not run. Absent for a check that has not run yet",
			[]string{"asset_key", "check_name", "status", "severity"},
			nil,
		),
		assetMetadataValueDesc: prometheus.NewDesc(
			"dagster_asset_metadata_value",
			"A numeric metadata value (int or float) recorded on an asset's latest materialization, for the asset keys and labels listed in ASSET_METADATA_VALUES. partition is the key of the partition materialized last, and empty for an asset that is not partitioned; re-running an old partition moves the series to it. Absent for an asset with no materialization, and a label the materialization lacks or records as something else (text, URL, NaN)",
			[]string{"asset_key", "partition", "label"},
			nil,
		),
		assetMetadataTimestampDesc: prometheus.NewDesc(
			"dagster_asset_metadata_timestamp_seconds",
			"Unix timestamp of the materialization the dagster_asset_metadata_value series of an asset were read from. Unlike the last-materialization timestamp, a failed run does not move it, so time() - metric is how long the values have been stale. Exported as a timestamp rather than an age so it is computed at query time, not frozen at scrape time",
			[]string{"asset_key", "partition"},
			nil,
		),
		backfillsDesc: prometheus.NewDesc(
			"dagster_backfills",
			"Number of backfills in each status among the most recent ones Dagster returns (status is the lowercased BulkActionStatus). Every known status is always present once the backfills have been read, so a status > 0 can alert. active means REQUESTED, CANCELING or FAILING; REQUESTED covers a backfill whose runs are executing",
			[]string{"status"},
			nil,
		),
		backfillOldestActiveDesc: prometheus.NewDesc(
			"dagster_backfill_oldest_active_timestamp_seconds",
			"Unix timestamp at which the oldest backfill that is still active (REQUESTED, CANCELING or FAILING) was created. Absent while no backfill is active. Exported as a timestamp rather than an age so it is computed at query time (time() - metric), not frozen at scrape time",
			nil,
			nil,
		),
		opPoolActiveSlotsDesc: prometheus.NewDesc(
			"dagster_op_pool_concurrency_active_slots",
			"Number of slots currently claimed (steps actively running) against an op/step concurrency pool, per pool",
			[]string{"pool"},
			nil,
		),
		opPoolAssignedStepsDesc: prometheus.NewDesc(
			"dagster_op_pool_concurrency_assigned_steps",
			"Number of steps assigned a slot against an op/step concurrency pool but not yet running, per pool",
			[]string{"pool"},
			nil,
		),
		opPoolPendingStepsDesc: prometheus.NewDesc(
			"dagster_op_pool_concurrency_pending_steps",
			"Number of steps waiting for a slot against an op/step concurrency pool, not yet assigned one, per pool",
			[]string{"pool"},
			nil,
		),
		opPoolLimitDesc: prometheus.NewDesc(
			"dagster_op_pool_concurrency_limit",
			"Effective concurrency limit (number of slots) configured for an op/step concurrency pool, per pool. Absent for a pool Dagster reports no limit for (see docs/metrics.md)",
			[]string{"pool", "using_default_limit"},
			nil,
		),
		runQueueMaxConcurrentRunsDesc: prometheus.NewDesc(
			"dagster_run_queue_max_concurrent_runs",
			"Maximum number of runs the queued run coordinator may execute at once. Absent when Dagster reports no run queue config",
			nil,
			nil,
		),
		autoMaterializePausedDesc: prometheus.NewDesc(
			"dagster_auto_materialize_paused",
			"Whether automation is paused for the whole instance (1) or not (0), from instance.autoMaterializePaused. Dagster starts a new instance paused, so 1 is normal when no asset uses automation",
			nil,
			nil,
		),
		jobTagsDesc: newJobTagsDesc(nil),
		jobAutomationDesc: prometheus.NewDesc(
			"dagster_job_automation_running",
			"Whether a schedule or sensor that is turned on launches the job (1) or not (0). A job that is only launched some other way, such as by hand or through the API, reads 0",
			[]string{"job_name", "location"},
			nil,
		),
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
	ch <- c.activeRunsDesc
	ch <- c.lastRunStatusDesc
	ch <- c.scrapeDurationDesc
	ch <- c.lastScrapeSuccessDesc
	ch <- c.codeLocationLoadErrorDesc
	ch <- c.lastRunDurationDesc
	ch <- c.lastRunEndTimestampDesc
	ch <- c.lastSuccessTimestampDesc
	ch <- c.activeRunDurationDesc
	ch <- c.concurrencyKeyBacklogDesc
	ch <- c.scheduleStatusDesc
	ch <- c.scheduleTickStatusDesc
	ch <- c.scheduleTickTimestampDesc
	ch <- c.sensorStatusDesc
	ch <- c.sensorTickStatusDesc
	ch <- c.sensorTickTimestampDesc
	ch <- c.daemonHealthyDesc
	ch <- c.daemonLastHeartbeatDesc
	ch <- c.agentsDesc
	ch <- c.agentLastHeartbeatDesc
	ch <- c.assetStaleStatusDesc
	ch <- c.assetLastMaterializationStatusDesc
	ch <- c.assetLastMaterializationTimestampDesc
	ch <- c.assetCheckStatusDesc
	ch <- c.backfillsDesc
	ch <- c.assetMetadataValueDesc
	ch <- c.assetMetadataTimestampDesc
	ch <- c.backfillOldestActiveDesc
	ch <- c.opPoolActiveSlotsDesc
	ch <- c.opPoolAssignedStepsDesc
	ch <- c.opPoolPendingStepsDesc
	ch <- c.opPoolLimitDesc
	ch <- c.runQueueMaxConcurrentRunsDesc
	ch <- c.autoMaterializePausedDesc
	ch <- c.jobTagsDesc
	ch <- c.jobAutomationDesc
	c.completedRunsCounter.Describe(ch)
	c.scrapeErrorsCounter.Describe(ch)
	graphQLRequestDuration.Describe(ch)
}

func (c *DagsterCollector) Collect(ch chan<- prometheus.Metric) {
	reflectActiveRuns(c, ch)
	reflectLastRun(c, ch)
	reflectScrapeHealth(c, ch)
	reflectCodeLocationStatus(c, ch)
	reflectConcurrencyKeyBacklog(c, ch)
	reflectScheduleStatus(c, ch)
	reflectScheduleTickStatus(c, ch)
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
	c.scrapeErrorsCounter.Collect(ch)
	graphQLRequestDuration.Collect(ch)
}
