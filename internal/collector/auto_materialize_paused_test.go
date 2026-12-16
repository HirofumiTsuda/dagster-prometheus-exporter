package collector

import (
	"io"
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

// autoMaterializePausedServer answers the pause query with pausedBody and
// every other query with the usual op pool and run queue bodies. A status of
// 0 means 200.
func autoMaterializePausedServer(t *testing.T, pausedBody string, pausedStatus int) *httptest.Server {
	t.Helper()
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requestBody, err := io.ReadAll(r.Body)
		assert.NoError(t, err)
		response := concurrencyLimitsBody
		switch {
		case strings.Contains(string(requestBody), "autoMaterializePaused"):
			if pausedStatus != 0 {
				w.WriteHeader(pausedStatus)
				return
			}
			response = pausedBody
		case strings.Contains(string(requestBody), "runQueueConfig"):
			response = runQueueConfigBody
		}
		w.Header().Set("Content-Type", "application/json")
		_, err = w.Write([]byte(response))
		assert.NoError(t, err)
	}))
	t.Cleanup(ts.Close)
	return ts
}

// reflectedAutoMaterializePaused returns every value the gauge reflector
// emits, asserting the metric shape on the way.
func reflectedAutoMaterializePaused(t *testing.T, c *DagsterCollector) []float64 {
	t.Helper()
	ch := make(chan prometheus.Metric, 8)
	go func() {
		reflectAutoMaterializePaused(c, ch)
		close(ch)
	}()
	var values []float64
	for m := range ch {
		assert.Contains(t, m.Desc().String(), "dagster_auto_materialize_paused")
		var dm dto.Metric
		require.NoError(t, m.Write(&dm))
		assert.Empty(t, dm.GetLabel())
		values = append(values, dm.GetGauge().GetValue())
	}
	return values
}

func TestAutoMaterializePausedIsOneWhenPausedAndZeroWhenNot(t *testing.T) {
	for name, tc := range map[string]struct {
		body string
		want float64
	}{
		"paused":     {autoMaterializePausedTrueBody, 1},
		"not paused": {autoMaterializePausedFalseBody, 0},
	} {
		t.Run(name, func(t *testing.T) {
			ts := autoMaterializePausedServer(t, tc.body, 0)
			c := NewDagsterCollector(t.Context(), ts.URL, "", time.Hour, time.Hour, 500, 5*time.Minute)
			require.NoError(t, CollectOpPoolConcurrency(t.Context(), c))

			assert.Equal(t, []float64{tc.want}, reflectedAutoMaterializePaused(t, c))
		})
	}
}

func TestAutoMaterializePausedIsAbsentBeforeTheFirstRead(t *testing.T) {
	c := NewDagsterCollector(t.Context(), "http://127.0.0.1:0", "", time.Hour, time.Hour, 500, 5*time.Minute)

	assert.Empty(t, reflectedAutoMaterializePaused(t, c),
		"before a successful read the gauge must be absent, not 0 (not paused)")
}

func TestAutoMaterializePausedFailureKeepsOtherSeriesAndTheLastValue(t *testing.T) {
	ts := autoMaterializePausedServer(t, autoMaterializePausedTrueBody, 0)
	c := NewDagsterCollector(t.Context(), ts.URL, "", time.Hour, time.Hour, 500, 5*time.Minute)
	require.NoError(t, CollectOpPoolConcurrency(t.Context(), c))
	require.Equal(t, []float64{1}, reflectedAutoMaterializePaused(t, c))

	// The next scrape: the pause query fails, everything else answers.
	failing := autoMaterializePausedServer(t, "", http.StatusInternalServerError)
	c.client.endpoint = failing.URL
	require.NoError(t, CollectOpPoolConcurrency(t.Context(), c),
		"a failed pause query must not fail the collector")

	assert.Contains(t, c.opPoolConcurrency, "db_pool",
		"a failed pause query must not drop the op pool series")
	require.NotNil(t, c.runQueueMaxConcurrentRuns,
		"a failed pause query must not drop the run queue limit")
	assert.Equal(t, []float64{1}, reflectedAutoMaterializePaused(t, c),
		"a failed pause query keeps the last value")
}

func TestAutoMaterializePausedFailureOnTheFirstReadLeavesTheGaugeAbsent(t *testing.T) {
	ts := autoMaterializePausedServer(t, "", http.StatusInternalServerError)
	c := NewDagsterCollector(t.Context(), ts.URL, "", time.Hour, time.Hour, 500, 5*time.Minute)
	require.NoError(t, CollectOpPoolConcurrency(t.Context(), c))

	assert.Contains(t, c.opPoolConcurrency, "db_pool")
	assert.Empty(t, reflectedAutoMaterializePaused(t, c))
}

func TestAutoMaterializePausedTurnsOverWhenTheInstanceIsResumed(t *testing.T) {
	ts := autoMaterializePausedServer(t, autoMaterializePausedTrueBody, 0)
	c := NewDagsterCollector(t.Context(), ts.URL, "", time.Hour, time.Hour, 500, 5*time.Minute)
	require.NoError(t, CollectOpPoolConcurrency(t.Context(), c))
	require.Equal(t, []float64{1}, reflectedAutoMaterializePaused(t, c))

	resumed := autoMaterializePausedServer(t, autoMaterializePausedFalseBody, 0)
	c.client.endpoint = resumed.URL
	require.NoError(t, CollectOpPoolConcurrency(t.Context(), c))

	assert.Equal(t, []float64{0}, reflectedAutoMaterializePaused(t, c))
}
