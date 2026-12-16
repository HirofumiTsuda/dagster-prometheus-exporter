package collector

import (
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// concurrencyLimitsBody mirrors what a live Dagster 1.13.15 returns: one
// pool with a mix of active/assigned/pending steps and an explicit limit,
// one idle pool sitting on the instance-wide default limit, and one pool
// that has claimed slots but has no limit at all (the nullable case).
const concurrencyLimitsBody = `{
	"data": {
		"instance": {
			"concurrencyLimits": [
				{"concurrencyKey": "db_pool", "activeSlotCount": 2, "assignedStepCount": 1, "pendingStepCount": 3, "limit": 4, "usingDefaultLimit": false},
				{"concurrencyKey": "idle_pool", "activeSlotCount": 0, "assignedStepCount": 0, "pendingStepCount": 0, "limit": 1, "usingDefaultLimit": true},
				{"concurrencyKey": "no_limit_pool", "activeSlotCount": 1, "assignedStepCount": 0, "pendingStepCount": 0, "limit": null, "usingDefaultLimit": null}
			]
		}
	}
}`

const autoMaterializePausedTrueBody = `{"data":{"instance":{"autoMaterializePaused":true}}}`
const autoMaterializePausedFalseBody = `{"data":{"instance":{"autoMaterializePaused":false}}}`

const runQueueConfigBody = `{"data":{"instance":{"runQueueConfig":{"maxConcurrentRuns":10}}}}`
const runQueueConfigNullBody = `{"data":{"instance":{"runQueueConfig":null}}}`

const runQueueConfigUnlimitedBody = `{"data":{"instance":{"runQueueConfig":{"maxConcurrentRuns":-1}}}}`
const runQueueConfigZeroBody = `{"data":{"instance":{"runQueueConfig":{"maxConcurrentRuns":0}}}}`

// reflectOneRunQueueMaxConcurrentRuns runs the gauge reflector and returns its
// single exported value, asserting the metric shape on the way through.
func reflectOneRunQueueMaxConcurrentRuns(t *testing.T, c *DagsterCollector) float64 {
	t.Helper()
	ch := make(chan prometheus.Metric, 8)
	go func() {
		reflectRunQueueMaxConcurrentRuns(c, ch)
		close(ch)
	}()
	var values []float64
	for m := range ch {
		assert.Contains(t, m.Desc().String(), "dagster_run_queue_max_concurrent_runs")
		var dm dto.Metric
		require.NoError(t, m.Write(&dm))
		assert.Empty(t, dm.GetLabel())
		values = append(values, dm.GetGauge().GetValue())
	}
	require.Len(t, values, 1)
	return values[0]
}

func TestReflectRunQueueMaxConcurrentRunsUnlimited(t *testing.T) {
	// Dagster's -1 sentinel means "no limit". It must be exported as +Inf so a
	// backlog > limit alert stays false and backlog / limit evaluates to 0.
	ts := concurrencyLimitsServer(t, concurrencyLimitsBody, runQueueConfigUnlimitedBody)
	c := NewDagsterCollector(t.Context(), ts.URL, "", time.Hour, time.Hour, 500, 5*time.Minute)
	require.NoError(t, CollectOpPoolConcurrency(t.Context(), c))
	require.NotNil(t, c.runQueueMaxConcurrentRuns)
	assert.Equal(t, -1, *c.runQueueMaxConcurrentRuns)

	value := reflectOneRunQueueMaxConcurrentRuns(t, c)
	assert.True(t, math.IsInf(value, 1), "unlimited (-1) must be exported as +Inf, got %v", value)
}

func TestReflectRunQueueMaxConcurrentRunsZero(t *testing.T) {
	// 0 is a real value ("start no runs"), not a sentinel, so it stays 0.
	ts := concurrencyLimitsServer(t, concurrencyLimitsBody, runQueueConfigZeroBody)
	c := NewDagsterCollector(t.Context(), ts.URL, "", time.Hour, time.Hour, 500, 5*time.Minute)
	require.NoError(t, CollectOpPoolConcurrency(t.Context(), c))
	require.NotNil(t, c.runQueueMaxConcurrentRuns)

	value := reflectOneRunQueueMaxConcurrentRuns(t, c)
	assert.False(t, math.IsInf(value, 1))
	assert.Equal(t, float64(0), value)
}

// concurrencyLimitsServer answers both queries the op pool collector makes:
// instance.concurrencyLimits and instance.runQueueConfig.
func concurrencyLimitsServer(t *testing.T, limitsBody, queueBody string) *httptest.Server {
	t.Helper()
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requestBody, err := io.ReadAll(r.Body)
		assert.NoError(t, err)
		response := limitsBody
		if strings.Contains(string(requestBody), "runQueueConfig") {
			response = queueBody
		}
		if strings.Contains(string(requestBody), "autoMaterializePaused") {
			response = autoMaterializePausedTrueBody
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, err = w.Write([]byte(response))
		assert.NoError(t, err)
	}))
	t.Cleanup(ts.Close)
	return ts
}

func TestCollectOpPoolConcurrency(t *testing.T) {
	ts := concurrencyLimitsServer(t, concurrencyLimitsBody, runQueueConfigBody)
	c := NewDagsterCollector(t.Context(), ts.URL, "", time.Hour, time.Hour, 500, 5*time.Minute)

	require.NoError(t, CollectOpPoolConcurrency(t.Context(), c))

	require.Len(t, c.opPoolConcurrency, 3)

	dbPool := c.opPoolConcurrency["db_pool"]
	assert.Equal(t, 2, dbPool.activeSlots)
	assert.Equal(t, 1, dbPool.assignedSteps)
	assert.Equal(t, 3, dbPool.pendingSteps)
	require.True(t, dbPool.hasLimit)
	assert.Equal(t, 4, dbPool.limit)
	assert.False(t, dbPool.usingDefaultLimit)

	idlePool := c.opPoolConcurrency["idle_pool"]
	assert.Equal(t, 0, idlePool.activeSlots)
	require.True(t, idlePool.hasLimit)
	assert.Equal(t, 1, idlePool.limit)
	assert.True(t, idlePool.usingDefaultLimit)

	noLimitPool := c.opPoolConcurrency["no_limit_pool"]
	assert.Equal(t, 1, noLimitPool.activeSlots)
	assert.False(t, noLimitPool.hasLimit,
		"a null limit must stay unset, not become 0")

	require.NotNil(t, c.runQueueMaxConcurrentRuns,
		"a configured run queue limit must be captured")
	assert.Equal(t, 10, *c.runQueueMaxConcurrentRuns)
}

func TestCollectOpPoolConcurrencyReplacesMapWholesale(t *testing.T) {
	// A pool that goes idle and stops appearing in a later response must
	// disappear from c.opPoolConcurrency too -- unlike the run-queue
	// backlog, this collector relies on Dagster's own storage to keep
	// reporting an idle pool at zero, and should never itself zero-fill or
	// retain a pool that Dagster has stopped returning.
	ts := concurrencyLimitsServer(t, concurrencyLimitsBody, runQueueConfigBody)
	c := NewDagsterCollector(t.Context(), ts.URL, "", time.Hour, time.Hour, 500, 5*time.Minute)
	require.NoError(t, CollectOpPoolConcurrency(t.Context(), c))
	require.Contains(t, c.opPoolConcurrency, "db_pool")

	ts2 := concurrencyLimitsServer(t, `{"data": {"instance": {"concurrencyLimits": []}}}`, runQueueConfigNullBody)
	c.client.endpoint = ts2.URL
	require.NoError(t, CollectOpPoolConcurrency(t.Context(), c))

	assert.Empty(t, c.opPoolConcurrency)
	assert.Nil(t, c.runQueueMaxConcurrentRuns,
		"a null runQueueConfig must drop the gauge, not leave the old value")
}

func TestReflectOpPoolConcurrencyMetrics(t *testing.T) {
	ts := concurrencyLimitsServer(t, concurrencyLimitsBody, runQueueConfigBody)
	c := NewDagsterCollector(t.Context(), ts.URL, "", time.Hour, time.Hour, 500, 5*time.Minute)
	require.NoError(t, CollectOpPoolConcurrency(t.Context(), c))

	ch := make(chan prometheus.Metric, 32)
	go func() {
		reflectOpPoolConcurrency(c, ch)
		close(ch)
	}()

	active := make(map[string]float64)
	assigned := make(map[string]float64)
	pending := make(map[string]float64)
	limit := make(map[string]float64)
	usingDefaultLimit := make(map[string]string)
	for m := range ch {
		var dm dto.Metric
		require.NoError(t, m.Write(&dm))
		labels := make(map[string]string)
		for _, l := range dm.GetLabel() {
			labels[l.GetName()] = l.GetValue()
		}
		pool := labels["pool"]
		switch desc := m.Desc().String(); {
		case strings.Contains(desc, "dagster_op_pool_concurrency_active_slots"):
			active[pool] = dm.GetGauge().GetValue()
		case strings.Contains(desc, "dagster_op_pool_concurrency_assigned_steps"):
			assigned[pool] = dm.GetGauge().GetValue()
		case strings.Contains(desc, "dagster_op_pool_concurrency_pending_steps"):
			pending[pool] = dm.GetGauge().GetValue()
		case strings.Contains(desc, "dagster_op_pool_concurrency_limit"):
			limit[pool] = dm.GetGauge().GetValue()
			usingDefaultLimit[pool] = labels["using_default_limit"]
		}
	}

	assert.Equal(t, float64(2), active["db_pool"])
	assert.Equal(t, float64(1), assigned["db_pool"])
	assert.Equal(t, float64(3), pending["db_pool"])
	assert.Equal(t, float64(4), limit["db_pool"])
	assert.Equal(t, "false", usingDefaultLimit["db_pool"])

	assert.Equal(t, float64(0), active["idle_pool"])
	assert.Equal(t, float64(1), limit["idle_pool"])
	assert.Equal(t, "true", usingDefaultLimit["idle_pool"])

	assert.Equal(t, float64(1), active["no_limit_pool"])
	assert.NotContains(t, limit, "no_limit_pool",
		"a pool with no reported limit must produce no dagster_op_pool_concurrency_limit series at all")
}

func TestReflectRunQueueMaxConcurrentRuns(t *testing.T) {
	ts := concurrencyLimitsServer(t, concurrencyLimitsBody, runQueueConfigBody)
	c := NewDagsterCollector(t.Context(), ts.URL, "", time.Hour, time.Hour, 500, 5*time.Minute)
	require.NoError(t, CollectOpPoolConcurrency(t.Context(), c))

	ch := make(chan prometheus.Metric, 8)
	go func() {
		reflectRunQueueMaxConcurrentRuns(c, ch)
		close(ch)
	}()

	var values []float64
	for m := range ch {
		assert.Contains(t, m.Desc().String(), "dagster_run_queue_max_concurrent_runs")
		var dm dto.Metric
		require.NoError(t, m.Write(&dm))
		assert.Empty(t, dm.GetLabel())
		values = append(values, dm.GetGauge().GetValue())
	}
	assert.Equal(t, []float64{10}, values)
}

func TestCollectRunQueueConfigNullOmitsMetric(t *testing.T) {
	ts := concurrencyLimitsServer(t, concurrencyLimitsBody, runQueueConfigNullBody)
	c := NewDagsterCollector(t.Context(), ts.URL, "", time.Hour, time.Hour, 500, 5*time.Minute)
	require.NoError(t, CollectOpPoolConcurrency(t.Context(), c))

	assert.Nil(t, c.runQueueMaxConcurrentRuns)
	assert.Contains(t, c.opPoolConcurrency, "db_pool",
		"a null run queue config must not affect op pool collection")

	ch := make(chan prometheus.Metric, 8)
	go func() {
		reflectRunQueueMaxConcurrentRuns(c, ch)
		close(ch)
	}()
	for m := range ch {
		t.Errorf("a null run queue config must emit no metric, got %s", m.Desc())
	}
}

func TestCollectRunQueueConfigFailureKeepsOpPoolSeries(t *testing.T) {
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requestBody, err := io.ReadAll(r.Body)
		assert.NoError(t, err)
		if strings.Contains(string(requestBody), "runQueueConfig") {
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, err = w.Write([]byte(concurrencyLimitsBody))
		assert.NoError(t, err)
	}))
	defer ts.Close()

	c := NewDagsterCollector(t.Context(), ts.URL, "", time.Hour, time.Hour, 500, 5*time.Minute)
	require.NoError(t, CollectOpPoolConcurrency(t.Context(), c))
	assert.Contains(t, c.opPoolConcurrency, "db_pool",
		"a failed run queue query must not drop the op pool series")
	assert.Nil(t, c.runQueueMaxConcurrentRuns)
}

func TestCollectOpPoolConcurrencyReturnsErrorOnServerError(t *testing.T) {
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer ts.Close()

	c := NewDagsterCollector(t.Context(), ts.URL, "", time.Hour, time.Hour, 500, 5*time.Minute)
	assert.Error(t, CollectOpPoolConcurrency(t.Context(), c))
}
