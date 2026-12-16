package collector

import (
	"context"
	"log"
	"math"

	"github.com/prometheus/client_golang/prometheus"
)

// opPoolConcurrencyEntry is one op pool's most recently observed slot
// accounting.
//
// A step behind a pool passes through up to three states, not two: pending
// (waiting for a slot, unassigned) -> assigned (a slot has been reserved for
// it, but it hasn't started) -> active (the slot is claimed and the step is
// running). Dropping the "assigned" state would undercount how many steps
// are actually behind a pool, so all three are tracked separately rather
// than collapsing assigned into pending or active.
type opPoolConcurrencyEntry struct {
	activeSlots   int
	assignedSteps int
	pendingSteps  int
	// hasLimit gates emitting dagster_op_pool_concurrency_limit, the same
	// pattern reflectAssetStatus uses for lastMaterializationStatus == "":
	// limit is nullable in the schema (see GraphQLConcurrencyLimitsResponse),
	// so a pool with neither slots nor a configured default has none to
	// report.
	hasLimit          bool
	limit             int
	usingDefaultLimit bool
}

// CollectOpPoolConcurrency reports Dagster's op/step "pool" concurrency
// accounting: how many slots are claimed, how many steps are queued behind
// a pool, and its effective limit. It also reads instance.runQueueConfig
// for the instance-wide dagster_run_queue_max_concurrent_runs gauge, and
// instance.autoMaterializePaused for dagster_auto_materialize_paused.
//
// This is a different mechanism from dagster_run_queue_concurrency_key_backlog
// (see concurrencyKeyTag's doc comment in collector.go), which tracks whole
// *runs* stuck behind a run-level dagster/concurrency_key tag.
// instance.concurrencyLimits is exactly the wrong field for that question —
// but it's exactly the right one for op-pool visibility, a genuinely
// separate gap (#111). The two mechanisms' labels are kept visibly distinct
// (concurrency_key vs pool below) so a reader doesn't conflate them despite
// the similar metric names.
//
// Unlike the run-queue backlog, no exporter-side zero-fill is needed here.
// instance.concurrencyLimits is sourced from Dagster's own event-log storage
// (SqlEventLogStorage.get_concurrency_keys, read against the pinned
// 1.13.15), which persistently remembers every pool that has ever claimed a
// slot and keeps returning it -- with zero counts -- once it goes idle. So
// CollectOpPoolConcurrency just replaces c.opPoolConcurrency wholesale on
// every scrape, the same pattern as CollectDaemonHealth/CollectAssetStatus:
// a pool that has never been used simply doesn't appear, which is the
// correct "never seen" signal without this exporter growing an unbounded
// map of its own the way #81 flagged for the run-queue backlog.
//
// instance and concurrencyLimits are both top-level, non-null fields -- not
// reachable via repositoriesOrError -- so this is its own query and its own
// collector, the same reasoning as CollectDaemonHealth.
func CollectOpPoolConcurrency(ctx context.Context, c *DagsterCollector) error {
	req := getConcurrencyLimitsRequest()

	resp, err := query[GraphQLConcurrencyLimitsResponse](ctx, req, c.client)
	if err != nil {
		log.Printf("failed to collect op pool concurrency from dagster: %v", err)
		return err
	}

	limits := resp.Data.Instance.ConcurrencyLimits
	entries := make(map[string]opPoolConcurrencyEntry, len(limits))
	for _, l := range limits {
		entry := opPoolConcurrencyEntry{
			activeSlots:   l.ActiveSlotCount,
			assignedSteps: l.AssignedStepCount,
			pendingSteps:  l.PendingStepCount,
		}
		if l.Limit != nil {
			entry.hasLimit = true
			entry.limit = *l.Limit
			if l.UsingDefaultLimit != nil {
				entry.usingDefaultLimit = *l.UsingDefaultLimit
			}
		}
		entries[l.ConcurrencyKey] = entry
	}

	// The run queue limit is read here, in the collector that already reads
	// concurrency data from instance, rather than in a new collector with its
	// own ENABLED switch. A failed query leaves the op pool series alone and
	// keeps the last value this gauge had, the way the other collectors keep
	// their last good response.
	runQueueResp, runQueueErr := query[GraphQLRunQueueConfigResponse](ctx, getRunQueueConfigRequest(), c.client)
	var maxConcurrentRuns *int
	if runQueueErr != nil {
		log.Printf("failed to collect run queue config from dagster: %v", runQueueErr)
	} else if runQueueConfig := runQueueResp.Data.Instance.RunQueueConfig; runQueueConfig != nil {
		value := runQueueConfig.MaxConcurrentRuns
		maxConcurrentRuns = &value
	}

	// The automation pause is read the same way, in its own request: a failed
	// query, or a Dagster that does not have the field, leaves the other
	// series alone and keeps the last value.
	pausedResp, pausedErr := query[GraphQLAutoMaterializePausedResponse](ctx, getAutoMaterializePausedRequest(), c.client)
	if pausedErr != nil {
		log.Printf("failed to collect auto materialize paused from dagster: %v", pausedErr)
	}

	c.mutex.Lock()
	defer c.mutex.Unlock()

	c.opPoolConcurrency = entries
	if runQueueErr == nil {
		c.runQueueMaxConcurrentRuns = maxConcurrentRuns
	}
	if pausedErr == nil {
		paused := pausedResp.Data.Instance.AutoMaterializePaused
		c.autoMaterializePaused = &paused
	}

	return nil
}

// reflectOpPoolConcurrency emits dagster_op_pool_concurrency_active_slots,
// _assigned_steps, _pending_steps, and _limit from a single locked pass, the
// same reasoning as reflectDaemonHealth: all four come from one entry per
// pool.
func reflectOpPoolConcurrency(c *DagsterCollector, ch chan<- prometheus.Metric) {
	c.mutex.Lock()
	defer c.mutex.Unlock()

	for pool, entry := range c.opPoolConcurrency {
		ch <- prometheus.MustNewConstMetric(
			c.opPoolActiveSlotsDesc,
			prometheus.GaugeValue,
			float64(entry.activeSlots),
			pool,
		)
		ch <- prometheus.MustNewConstMetric(
			c.opPoolAssignedStepsDesc,
			prometheus.GaugeValue,
			float64(entry.assignedSteps),
			pool,
		)
		ch <- prometheus.MustNewConstMetric(
			c.opPoolPendingStepsDesc,
			prometheus.GaugeValue,
			float64(entry.pendingSteps),
			pool,
		)

		if entry.hasLimit {
			usingDefaultLimit := "false"
			if entry.usingDefaultLimit {
				usingDefaultLimit = "true"
			}
			ch <- prometheus.MustNewConstMetric(
				c.opPoolLimitDesc,
				prometheus.GaugeValue,
				float64(entry.limit),
				pool,
				usingDefaultLimit,
			)
		}
	}
}

// reflectRunQueueMaxConcurrentRuns emits the instance-wide run queue limit
// when Dagster reported one. Dagster uses -1 to mean "no limit"; that sentinel
// is exported as +Inf so backlog/limit comparisons stay false rather than
// flipping true against a negative number.
func reflectRunQueueMaxConcurrentRuns(c *DagsterCollector, ch chan<- prometheus.Metric) {
	c.mutex.Lock()
	defer c.mutex.Unlock()

	if c.runQueueMaxConcurrentRuns == nil {
		return
	}

	value := float64(*c.runQueueMaxConcurrentRuns)
	if *c.runQueueMaxConcurrentRuns == -1 {
		value = math.Inf(1)
	}

	ch <- prometheus.MustNewConstMetric(
		c.runQueueMaxConcurrentRunsDesc,
		prometheus.GaugeValue,
		value,
	)
}

// reflectAutoMaterializePaused emits 1 when automation is paused for the
// instance and 0 when it is not. Nothing is emitted before the first
// successful read.
func reflectAutoMaterializePaused(c *DagsterCollector, ch chan<- prometheus.Metric) {
	c.mutex.Lock()
	defer c.mutex.Unlock()

	if c.autoMaterializePaused == nil {
		return
	}

	value := 0.0
	if *c.autoMaterializePaused {
		value = 1
	}

	ch <- prometheus.MustNewConstMetric(
		c.autoMaterializePausedDesc,
		prometheus.GaugeValue,
		value,
	)
}

// opPoolDescs holds the metric descriptors that op_pool_concurrency.go exports.
type opPoolDescs struct {
	opPoolActiveSlotsDesc         *prometheus.Desc
	opPoolAssignedStepsDesc       *prometheus.Desc
	opPoolPendingStepsDesc        *prometheus.Desc
	opPoolLimitDesc               *prometheus.Desc
	runQueueMaxConcurrentRunsDesc *prometheus.Desc
	autoMaterializePausedDesc     *prometheus.Desc
}

func newOpPoolDescs() opPoolDescs {
	return opPoolDescs{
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
	}
}

func (d opPoolDescs) describe(ch chan<- *prometheus.Desc) {
	ch <- d.opPoolActiveSlotsDesc
	ch <- d.opPoolAssignedStepsDesc
	ch <- d.opPoolPendingStepsDesc
	ch <- d.opPoolLimitDesc
	ch <- d.runQueueMaxConcurrentRunsDesc
	ch <- d.autoMaterializePausedDesc
}
