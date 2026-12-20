package collector

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	dto "github.com/prometheus/client_model/go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestCollectCompletedRunsUsesIncrementalUpdatedAfter(t *testing.T) {
	var seenUpdatedAfter []float64
	call := 0

	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req GraphQLRequest
		require.NoError(t, json.NewDecoder(r.Body).Decode(&req))
		if v, ok := req.Variables["updatedAfter"]; ok && v != nil {
			seenUpdatedAfter = append(seenUpdatedAfter, v.(float64))
		} else {
			seenUpdatedAfter = append(seenUpdatedAfter, 0)
		}
		call++

		body := `{"data": {"runsOrError": {"__typename": "Runs", "results": []}}}`
		if call == 1 {
			body = `{
				"data": {
					"runsOrError": {
						"__typename": "Runs",
						"results": [
							{"runId": "run_1", "jobName": "job_a", "status": "SUCCESS", "endTime": 100, "updateTime": 1000}
						]
					}
				}
			}`
		}

		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, err := w.Write([]byte(body))
		require.NoError(t, err)
	}))
	defer ts.Close()

	lookback := 2 * time.Hour
	safetyMargin := 5 * time.Minute
	opts := testOptions(ts.URL)
	opts.LookbackWindow = lookback
	opts.RunsUpdatedAfterSafetyMargin = safetyMargin
	c := NewDagsterCollector(t.Context(), opts)

	require.NoError(t, CollectCompletedRuns(t.Context(), c))
	require.Len(t, seenUpdatedAfter, 1)
	expectedFirst := getUpdatedAfter(time.Now(), lookback)
	assert.InDelta(t, expectedFirst, seenUpdatedAfter[0], 5,
		"first scrape (no watermark yet) should fall back to the lookback window")
	assert.Equal(t, float64(1000), c.lastSeenUpdateTime, "watermark should advance to the max updateTime seen")

	require.NoError(t, CollectCompletedRuns(t.Context(), c))
	require.Len(t, seenUpdatedAfter, 2)
	assert.Equal(t, float64(1000)-safetyMargin.Seconds(), seenUpdatedAfter[1],
		"second scrape should use the watermark minus the safety margin, not the full lookback window again")
}

func TestCollectCompletedRunsTracksLastRunStatusAndDuration(t *testing.T) {
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, err := w.Write([]byte(`{
			"data": {
				"runsOrError": {
					"__typename": "Runs",
					"results": [
						{"runId": "run_1", "jobName": "job_a", "status": "FAILURE", "creationTime": 0, "endTime": 100, "repositoryOrigin": {"repositoryName": "__repository__", "repositoryLocationName": "loc_a"}},
						{"runId": "run_2", "jobName": "job_a", "status": "SUCCESS", "creationTime": 150, "endTime": 200, "repositoryOrigin": {"repositoryName": "__repository__", "repositoryLocationName": "loc_a"}}
					]
				}
			}
		}`))
		if err != nil {
			t.Fatalf("failed to write mock response: %v", err)
		}
	}))
	defer ts.Close()

	c := NewDagsterCollector(t.Context(), testOptions(ts.URL))
	require.NoError(t, CollectCompletedRuns(t.Context(), c))

	assert.Equal(t, "SUCCESS", c.lastRunStatus[JobKey{JobName: "job_a", LocationName: "loc_a"}].status)

	// job_never_ran has never had a completed run, so it has nothing to
	// report yet: no seeded 0 duration, no seeded "unknown" status.
	neverRanKey := JobKey{JobName: "job_never_ran", LocationName: "loc_a"}
	assert.NotContains(t, c.lastRunStatus, neverRanKey)

	ch := make(chan prometheus.Metric, 8)
	go func() {
		reflectLastRun(c, ch)
		close(ch)
	}()

	var infoMetric, durationMetric *dto.Metric
	for m := range ch {
		var dm dto.Metric
		require.NoError(t, m.Write(&dm))
		switch {
		case strings.Contains(m.Desc().String(), `fqName: "dagster_last_run_info"`):
			infoMetric = &dm
		case strings.Contains(m.Desc().String(), `fqName: "dagster_last_run_duration_seconds"`):
			durationMetric = &dm
		}
	}
	require.NotNil(t, infoMetric, "expected a dagster_last_run_info series")
	require.NotNil(t, durationMetric, "expected a dagster_last_run_duration_seconds series")

	assert.Equal(t, float64(1), infoMetric.GetGauge().GetValue())
	assert.Equal(t, float64(50), durationMetric.GetGauge().GetValue(),
		"duration should be endTime - creationTime of the most recent run (200-150), not the earlier one (100-0)")

	for _, m := range []*dto.Metric{infoMetric, durationMetric} {
		labels := make(map[string]string)
		for _, l := range m.GetLabel() {
			labels[l.GetName()] = l.GetValue()
		}
		assert.Equal(t, "job_a", labels["job_name"])
		assert.Equal(t, "loc_a", labels["location"])
		assert.Equal(t, "success", labels["status"])
	}
}

func TestCollectCompletedRunsCountsCanceledRuns(t *testing.T) {
	var seenStatuses []interface{}
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req GraphQLRequest
		require.NoError(t, json.NewDecoder(r.Body).Decode(&req))
		statuses, ok := req.Variables["statuses"].([]interface{})
		require.True(t, ok, "statuses variable should be a list")
		seenStatuses = statuses

		now := time.Now().Unix()
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, err := fmt.Fprintf(w, `{
			"data": {
				"runsOrError": {
					"__typename": "Runs",
					"results": [
						{"runId": "run_1", "jobName": "job_a", "status": "SUCCESS", "creationTime": %d, "endTime": %d, "repositoryOrigin": {"repositoryName": "__repository__", "repositoryLocationName": "loc_a"}},
						{"runId": "run_2", "jobName": "job_a", "status": "CANCELED", "creationTime": %d, "endTime": %d, "repositoryOrigin": {"repositoryName": "__repository__", "repositoryLocationName": "loc_a"}}
					]
				}
			}
		}`, now-160, now-60, now-40, now-10)
		if err != nil {
			t.Fatalf("failed to write mock response: %v", err)
		}
	}))
	defer ts.Close()

	c := NewDagsterCollector(t.Context(), testOptions(ts.URL))
	require.NoError(t, CollectCompletedRuns(t.Context(), c))

	assert.Contains(t, seenStatuses, "CANCELED", "the runs query should ask Dagster for canceled runs")

	canceled, err := c.completedRunsCounter.GetMetricWithLabelValues("job_a", "loc_a", "canceled")
	require.NoError(t, err)
	assert.Equal(t, float64(1), testutil.ToFloat64(canceled))

	success, err := c.completedRunsCounter.GetMetricWithLabelValues("job_a", "loc_a", "success")
	require.NoError(t, err)
	assert.Equal(t, float64(1), testutil.ToFloat64(success))

	entry := c.lastRunStatus[JobKey{JobName: "job_a", LocationName: "loc_a"}]
	assert.Equal(t, "CANCELED", entry.status, "a canceled run that ended last should be the job's last run")
	assert.Equal(t, float64(30), entry.duration)
}

func TestLastRunStatusPersistsAfterFallingOutOfLookbackWindow(t *testing.T) {
	call := 0
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		call++
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)

		body := `{
			"data": {
				"runsOrError": {
					"__typename": "Runs",
					"results": [
						{"runId": "run_1", "jobName": "job_a", "status": "SUCCESS", "endTime": 100, "repositoryOrigin": {"repositoryName": "__repository__", "repositoryLocationName": "loc_a"}}
					]
				}
			}
		}`
		if call > 1 {
			// Simulate the run aging out of the completed-runs lookback window:
			// the query now returns no results at all.
			body = `{
				"data": {
					"runsOrError": {
						"__typename": "Runs",
						"results": []
					}
				}
			}`
		}

		_, err := w.Write([]byte(body))
		if err != nil {
			t.Fatalf("failed to write mock response: %v", err)
		}
	}))
	defer ts.Close()

	c := NewDagsterCollector(t.Context(), testOptions(ts.URL))

	require.NoError(t, CollectCompletedRuns(t.Context(), c))
	require.Equal(t, "SUCCESS", c.lastRunStatus[JobKey{JobName: "job_a", LocationName: "loc_a"}].status)

	require.NoError(t, CollectCompletedRuns(t.Context(), c))
	assert.Equal(t, "SUCCESS", c.lastRunStatus[JobKey{JobName: "job_a", LocationName: "loc_a"}].status,
		"last known status should survive a scrape with no completed runs in range")
}

func TestPruneLastRunStatus(t *testing.T) {
	c := NewDagsterCollector(t.Context(), testOptions("http://example.invalid"))

	goneKey := JobKey{JobName: "gone_job", LocationName: "loc_a"}
	stillHereKey := JobKey{JobName: "job_a", LocationName: "loc_a"}
	c.lastRunStatus[goneKey] = lastRunEntry{status: "SUCCESS", endTime: 100}
	c.lastRunStatus[stillHereKey] = lastRunEntry{status: "FAILURE", endTime: 100}
	c.lastSuccessTime[goneKey] = 100
	c.lastSuccessTime[stillHereKey] = 50
	c.seededJobs[goneKey] = struct{}{}
	c.seededJobs[stillHereKey] = struct{}{}

	pruneLastRunStatus(c, map[JobKey]struct{}{stillHereKey: {}})

	assert.NotContains(t, c.lastRunStatus, goneKey)
	assert.Contains(t, c.lastRunStatus, stillHereKey)
	assert.NotContains(t, c.lastSuccessTime, goneKey)
	assert.Contains(t, c.lastSuccessTime, stillHereKey)
	assert.NotContains(t, c.seededJobs, goneKey, "a removed job is read again if it comes back")
	assert.Contains(t, c.seededJobs, stillHereKey)
}

func TestSeedCompletedRunsCounter(t *testing.T) {
	c := NewDagsterCollector(t.Context(), testOptions("http://example.invalid"))

	known := map[JobKey]struct{}{
		{JobName: "job_a", LocationName: "loc_a"}: {},
	}

	seedCompletedRunsCounter(c, known)

	for _, status := range completedStatuses {
		metric, err := c.completedRunsCounter.GetMetricWithLabelValues("job_a", "loc_a", strings.ToLower(status))
		require.NoError(t, err)
		assert.Equal(t, float64(0), testutil.ToFloat64(metric))
	}
}

func TestPruneCompletedRunsCounter(t *testing.T) {
	c := NewDagsterCollector(t.Context(), testOptions("http://example.invalid"))

	previous := map[JobKey]struct{}{
		{JobName: "gone_job", LocationName: "loc_a"}: {},
	}
	known := map[JobKey]struct{}{}

	seedCompletedRunsCounter(c, previous)
	pruneCompletedRunsCounter(c, known)

	ch := make(chan prometheus.Metric, 8)
	go func() {
		c.completedRunsCounter.Collect(ch)
		close(ch)
	}()

	count := 0
	for range ch {
		count++
	}
	assert.Equal(t, 0, count, "expected no series to remain for a pruned job")
}

func TestPruneCompletedRunsCounterRemovesStaleLocationNotInRoster(t *testing.T) {
	// Regression test: a run whose repositoryOrigin recorded an old location
	// name (e.g. an auto-generated grpc name from before location_name was
	// pinned) must not linger in dagster_completed_runs_total forever just
	// because that (job, location) pair never appears in the live roster.
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, err := fmt.Fprintf(w, `{
			"data": {
				"runsOrError": {
					"__typename": "Runs",
					"results": [
						{"runId": "run_1", "jobName": "job_a", "status": "SUCCESS", "endTime": %d, "repositoryOrigin": {"repositoryName": "__repository__", "repositoryLocationName": "old.module.path"}}
					]
				}
			}
		}`, time.Now().Unix()-10)
		if err != nil {
			t.Fatalf("failed to write mock response: %v", err)
		}
	}))
	defer ts.Close()

	c := NewDagsterCollector(t.Context(), testOptions(ts.URL))
	require.NoError(t, CollectCompletedRuns(t.Context(), c))

	metric, err := c.completedRunsCounter.GetMetricWithLabelValues("job_a", "old.module.path", "success")
	require.NoError(t, err)
	assert.Equal(t, float64(1), testutil.ToFloat64(metric))

	// The live roster now reports "job_a" under a renamed, pinned location.
	known := map[JobKey]struct{}{
		{JobName: "job_a", LocationName: "current-location"}: {},
	}
	pruneCompletedRunsCounter(c, known)

	ch := make(chan prometheus.Metric, 8)
	go func() {
		c.completedRunsCounter.Collect(ch)
		close(ch)
	}()

	for m := range ch {
		var dm dto.Metric
		require.NoError(t, m.Write(&dm))
		for _, l := range dm.GetLabel() {
			if l.GetName() == "location" {
				assert.NotEqual(t, "old.module.path", l.GetValue(), "stale location series should have been pruned")
			}
		}
	}
}

func TestCollectCompletedRunsReturnsErrorOnServerError(t *testing.T) {
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer ts.Close()

	c := NewDagsterCollector(t.Context(), testOptions(ts.URL))

	assert.Error(t, CollectCompletedRuns(t.Context(), c))
}

func runsResponse(runs ...string) string {
	return `{"data":{"runsOrError":{"__typename":"Runs","results":[` + strings.Join(runs, ",") + `]}}}`
}

func completedRun(id, job string, end, update int64) string {
	return fmt.Sprintf(`{"runId":%q,"jobName":%q,"status":"SUCCESS","creationTime":%d,"endTime":%d,"updateTime":%d,"repositoryOrigin":{"repositoryName":"repo","repositoryLocationName":"loc"}}`,
		id, job, end-10, end, update)
}

func TestCollectCompletedRunsDoesNotRecountARunTaggedLongAfterItFinished(t *testing.T) {
	base := time.Now().Unix()
	responses := []string{
		// A run finishes and is counted.
		runsResponse(completedRun("run_a", "job_a", base, base)),
		// Later runs move the watermark an hour past it.
		runsResponse(completedRun("run_b", "job_b", base+3600, base+3600)),
		// Dagster adds a tag to the first run, which bumps its updateTime and
		// brings it back, although it finished long before this window.
		runsResponse(completedRun("run_a", "job_a", base, base+7200)),
	}
	call := 0
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, err := w.Write([]byte(responses[call]))
		require.NoError(t, err)
		call++
	}))
	defer ts.Close()

	c := NewDagsterCollector(t.Context(), testOptions(ts.URL))
	jobA := c.completedRunsCounter.WithLabelValues("job_a", "loc", "success")

	require.NoError(t, CollectCompletedRuns(t.Context(), c))
	require.NoError(t, CollectCompletedRuns(t.Context(), c))
	assert.Equal(t, float64(1), testutil.ToFloat64(jobA))

	// The entry expires while the run is out of the window.
	c.processedRuns.Delete("run_a")
	require.NoError(t, CollectCompletedRuns(t.Context(), c))

	assert.Equal(t, float64(1), testutil.ToFloat64(jobA),
		"a run that finished before the window and was only tagged later is not a new completion")
}

// attemptRun is a run of job_a in loc with the given status. willRetry is the
// value of its dagster/will_retry tag, or "" for no tag.
func attemptRun(id, status string, end, update int64, willRetry string) string {
	tags := ""
	if willRetry != "" {
		tags = fmt.Sprintf(`{"key":"dagster/will_retry","value":%q}`, willRetry)
	}
	return fmt.Sprintf(`{"runId":%q,"jobName":"job_a","status":%q,"creationTime":%d,"endTime":%d,"updateTime":%d,"tags":[%s],"repositoryOrigin":{"repositoryName":"repo","repositoryLocationName":"loc"}}`,
		id, status, end-10, end, update, tags)
}

// collectEach serves one response per CollectCompletedRuns call.
func collectEach(t *testing.T, responses ...string) *DagsterCollector {
	t.Helper()
	call := 0
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, err := w.Write([]byte(responses[call]))
		assert.NoError(t, err)
		call++
	}))
	t.Cleanup(ts.Close)
	return NewDagsterCollector(t.Context(), testOptions(ts.URL))
}

func TestLastRunSkipsFailedAttemptsThatWillBeRetried(t *testing.T) {
	base := time.Now().Unix()
	key := JobKey{JobName: "job_a", LocationName: "loc"}
	c := collectEach(t,
		runsResponse(attemptRun("run_a", "SUCCESS", base, base, "")),
		runsResponse(attemptRun("run_b", "FAILURE", base+10, base+10, "true")),
		runsResponse(attemptRun("run_c", "SUCCESS", base+20, base+20, "")),
	)

	require.NoError(t, CollectCompletedRuns(t.Context(), c))
	require.NoError(t, CollectCompletedRuns(t.Context(), c))
	assert.Equal(t, "run_a", c.lastRunStatus[key].runID,
		"a failed attempt Dagster retries is not the job's outcome")
	assert.Equal(t, float64(1), testutil.ToFloat64(c.completedRunsCounter.WithLabelValues("job_a", "loc", "failure")),
		"the attempt still counts as a completed run")

	require.NoError(t, CollectCompletedRuns(t.Context(), c))
	assert.Equal(t, "run_c", c.lastRunStatus[key].runID)
	assert.Equal(t, "SUCCESS", c.lastRunStatus[key].status)
}

func TestLastRunRecordsTheLastAttemptsFailure(t *testing.T) {
	base := time.Now().Unix()
	c := collectEach(t,
		runsResponse(attemptRun("run_a", "FAILURE", base, base, "true")),
		runsResponse(attemptRun("run_b", "FAILURE", base+10, base+10, "false")),
	)

	require.NoError(t, CollectCompletedRuns(t.Context(), c))
	require.NoError(t, CollectCompletedRuns(t.Context(), c))

	entry := c.lastRunStatus[JobKey{JobName: "job_a", LocationName: "loc"}]
	assert.Equal(t, "run_b", entry.runID)
	assert.Equal(t, "FAILURE", entry.status)
}

// Dagster writes dagster/will_retry after the FAILURE status, so a scrape can
// record the attempt before its tag exists. Once the tag lands, the run comes
// back (its updateTime moves) and must be undone.
func TestLastRunUndoesAnAttemptRecordedBeforeItsWillRetryTag(t *testing.T) {
	base := time.Now().Unix()
	key := JobKey{JobName: "job_a", LocationName: "loc"}

	t.Run("the outcome it replaced comes back", func(t *testing.T) {
		c := collectEach(t,
			runsResponse(attemptRun("run_a", "SUCCESS", base, base, "")),
			runsResponse(attemptRun("run_b", "FAILURE", base+10, base+10, "")),
			runsResponse(attemptRun("run_b", "FAILURE", base+10, base+11, "true")),
		)
		require.NoError(t, CollectCompletedRuns(t.Context(), c))
		require.NoError(t, CollectCompletedRuns(t.Context(), c))
		assert.Equal(t, "FAILURE", c.lastRunStatus[key].status)

		require.NoError(t, CollectCompletedRuns(t.Context(), c))
		assert.Equal(t, "run_a", c.lastRunStatus[key].runID)
		assert.Equal(t, "SUCCESS", c.lastRunStatus[key].status)
		assert.Equal(t, float64(base), c.lastRunStatus[key].endTime)
	})

	t.Run("a job with no earlier outcome has none again", func(t *testing.T) {
		c := collectEach(t,
			runsResponse(attemptRun("run_b", "FAILURE", base+10, base+10, "")),
			runsResponse(attemptRun("run_b", "FAILURE", base+10, base+11, "true")),
		)
		require.NoError(t, CollectCompletedRuns(t.Context(), c))
		require.NoError(t, CollectCompletedRuns(t.Context(), c))
		assert.NotContains(t, c.lastRunStatus, key)
	})
}

// gaugeValues returns every series of the named metric as exported, keyed by
// its labels ("name=value,...", in label-name order).
func gaugeValues(t *testing.T, c *DagsterCollector, name string) map[string]float64 {
	t.Helper()
	reg := prometheus.NewPedanticRegistry()
	require.NoError(t, reg.Register(c))
	families, err := reg.Gather()
	require.NoError(t, err)
	values := map[string]float64{}
	for _, family := range families {
		if family.GetName() != name {
			continue
		}
		for _, m := range family.GetMetric() {
			var labels []string
			for _, l := range m.GetLabel() {
				labels = append(labels, l.GetName()+"="+l.GetValue())
			}
			values[strings.Join(labels, ",")] = m.GetGauge().GetValue()
		}
	}
	return values
}

func TestLastSuccessTimestampSurvivesALaterFailure(t *testing.T) {
	base := time.Now().Unix()
	c := collectEach(t,
		runsResponse(attemptRun("run_a", "SUCCESS", base, base, "")),
		runsResponse(attemptRun("run_b", "FAILURE", base+10, base+10, "")),
		runsResponse(attemptRun("run_c", "SUCCESS", base+20, base+20, "")),
	)

	require.NoError(t, CollectCompletedRuns(t.Context(), c))
	require.NoError(t, CollectCompletedRuns(t.Context(), c))
	assert.Equal(t, map[string]float64{"job_name=job_a,location=loc": float64(base)},
		gaugeValues(t, c, "dagster_last_success_timestamp_seconds"))
	assert.Equal(t, map[string]float64{"job_name=job_a,location=loc,status=failure": float64(base + 10)},
		gaugeValues(t, c, "dagster_last_run_end_timestamp_seconds"),
		"the end timestamp follows the last run, whatever its status")

	require.NoError(t, CollectCompletedRuns(t.Context(), c))
	assert.Equal(t, map[string]float64{"job_name=job_a,location=loc": float64(base + 20)},
		gaugeValues(t, c, "dagster_last_success_timestamp_seconds"))
}

func TestLastSuccessTimestampDoesNotMoveBackForAnOlderRun(t *testing.T) {
	base := time.Now().Unix()
	c := collectEach(t,
		runsResponse(attemptRun("run_b", "SUCCESS", base+20, base+20, "")),
		// An older run comes back because something touched it later.
		runsResponse(attemptRun("run_a", "SUCCESS", base, base+30, "")),
	)

	require.NoError(t, CollectCompletedRuns(t.Context(), c))
	require.NoError(t, CollectCompletedRuns(t.Context(), c))
	assert.Equal(t, map[string]float64{"job_name=job_a,location=loc": float64(base + 20)},
		gaugeValues(t, c, "dagster_last_success_timestamp_seconds"))
}

func TestLastRunTimestampsAreAbsentForARunWithoutAnEndTime(t *testing.T) {
	c := collectEach(t, runsResponse(attemptRun("run_a", "SUCCESS", 0, time.Now().Unix(), "")))

	require.NoError(t, CollectCompletedRuns(t.Context(), c))
	assert.Empty(t, gaugeValues(t, c, "dagster_last_run_end_timestamp_seconds"),
		"an end time of 0 would read as 1970")
	assert.Empty(t, gaugeValues(t, c, "dagster_last_success_timestamp_seconds"))
}

func TestCollectCompletedRunsStillCountsARunWithoutAnEndTime(t *testing.T) {
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, err := w.Write([]byte(runsResponse(completedRun("run_a", "job_a", 0, time.Now().Unix()))))
		require.NoError(t, err)
	}))
	defer ts.Close()

	c := NewDagsterCollector(t.Context(), testOptions(ts.URL))
	require.NoError(t, CollectCompletedRuns(t.Context(), c))

	assert.Equal(t, float64(1), testutil.ToFloat64(c.completedRunsCounter.WithLabelValues("job_a", "loc", "success")),
		"Dagster recorded no end time, so the run cannot be judged old and is counted")
}

func TestCollectCompletedRunsDeduplicatesUntilCacheExpires(t *testing.T) {
	now := time.Now().Unix()
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, err := w.Write([]byte(runsResponse(completedRun("run_1", "job_a", now, now))))
		require.NoError(t, err)
	}))
	defer ts.Close()

	c := NewDagsterCollector(t.Context(), testOptions(ts.URL))
	counter := c.completedRunsCounter.WithLabelValues("job_a", "loc", "success")

	require.NoError(t, CollectCompletedRuns(t.Context(), c))
	require.NoError(t, CollectCompletedRuns(t.Context(), c))
	assert.Equal(t, float64(1), testutil.ToFloat64(counter),
		"the same run returned on consecutive scrapes should only be counted once")

	c.processedRuns.Set("run_1", struct{}{}, 10*time.Millisecond)
	time.Sleep(20 * time.Millisecond)
	require.NoError(t, CollectCompletedRuns(t.Context(), c))
	assert.Equal(t, float64(2), testutil.ToFloat64(counter),
		"a repeated run can be counted again after its processedRuns entry expires")
}

// timedRun is a run of job_a in loc with all of its times given. A start of 0
// leaves startTime out of the reply, as Dagster does for a run that has not
// started.
func timedRun(id, status string, creation, start, end, update float64) string {
	startField := ""
	if start > 0 {
		startField = fmt.Sprintf(`"startTime":%v,`, start)
	}
	return fmt.Sprintf(`{"runId":%q,"jobName":"job_a","status":%q,"creationTime":%v,%s"endTime":%v,"updateTime":%v,"repositoryOrigin":{"repositoryName":"repo","repositoryLocationName":"loc"}}`,
		id, status, creation, startField, end, update)
}

// histogramSample returns how many observations a histogram series has and
// their sum.
func histogramSample(t *testing.T, vec *prometheus.HistogramVec, labels ...string) (uint64, float64) {
	t.Helper()
	observer, err := vec.GetMetricWithLabelValues(labels...)
	require.NoError(t, err)
	var m dto.Metric
	require.NoError(t, observer.(prometheus.Metric).Write(&m))
	return m.GetHistogram().GetSampleCount(), m.GetHistogram().GetSampleSum()
}

func TestCollectCompletedRunsObservesRunDurationAndStartLatency(t *testing.T) {
	base := float64(time.Now().Unix())
	c := collectEach(t, runsResponse(
		timedRun("ok", "SUCCESS", base, base+30, base+90, base+90),
		timedRun("bad", "FAILURE", base, base+5, base+12, base+12),
	))

	require.NoError(t, CollectCompletedRuns(t.Context(), c))

	count, sum := histogramSample(t, c.runDuration, "job_a", "loc", "success")
	assert.Equal(t, uint64(1), count)
	assert.Equal(t, 60.0, sum, "a successful run is timed from its start to its end")
	count, sum = histogramSample(t, c.runDuration, "job_a", "loc", "failure")
	assert.Equal(t, uint64(1), count)
	assert.Equal(t, 7.0, sum)

	count, sum = histogramSample(t, c.runStartLatency, "job_a", "loc")
	assert.Equal(t, uint64(2), count, "the wait is observed for both runs, whatever their status")
	assert.Equal(t, 35.0, sum, "the wait is the time from creation to start")
}

func TestCollectCompletedRunsObservesARunOnce(t *testing.T) {
	base := float64(time.Now().Unix())
	run := timedRun("ok", "SUCCESS", base, base+30, base+90, base+90)
	c := collectEach(t, runsResponse(run), runsResponse(run))

	require.NoError(t, CollectCompletedRuns(t.Context(), c))
	require.NoError(t, CollectCompletedRuns(t.Context(), c))

	count, _ := histogramSample(t, c.runDuration, "job_a", "loc", "success")
	assert.Equal(t, uint64(1), count, "a run that comes back on the next scrape is not observed again")
	count, _ = histogramSample(t, c.runStartLatency, "job_a", "loc")
	assert.Equal(t, uint64(1), count)
}

func TestRunTimesAreNotObservedForRunsThatDidNotRunToAResult(t *testing.T) {
	base := float64(time.Now().Unix())
	tests := []struct {
		name string
		run  string
	}{
		// Dagster puts the time of the cancel in startTime, endTime and updateTime
		// of a run that was canceled in the queue.
		{"canceled in the queue", timedRun("r", "CANCELED", base, base+0.5, base+0.5, base+0.5)},
		{"canceled after it started", timedRun("r", "CANCELED", base, base+5, base+60, base+60)},
		{"no start time", timedRun("r", "FAILURE", base, 0, base+3, base+3)},
		{"ends before it starts", timedRun("r", "SUCCESS", base, base+30, base+10, base+10)},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := collectEach(t, runsResponse(tt.run))
			require.NoError(t, CollectCompletedRuns(t.Context(), c))

			assert.Equal(t, 0, testutil.CollectAndCount(c.runDuration), "no duration")
			if tt.name == "ends before it starts" {
				// Its wait is real, only its duration is not.
				count, _ := histogramSample(t, c.runStartLatency, "job_a", "loc")
				assert.Equal(t, uint64(1), count)
				return
			}
			assert.Equal(t, 0, testutil.CollectAndCount(c.runStartLatency), "no start latency")
		})
	}
}

func TestPruneCompletedRunsCounterAlsoRemovesRunTimes(t *testing.T) {
	base := float64(time.Now().Unix())
	c := collectEach(t, runsResponse(timedRun("ok", "SUCCESS", base, base+30, base+90, base+90)))
	require.NoError(t, CollectCompletedRuns(t.Context(), c))
	require.Equal(t, 1, testutil.CollectAndCount(c.runDuration))
	require.Equal(t, 1, testutil.CollectAndCount(c.runStartLatency))

	c.mutex.Lock()
	pruneCompletedRunsCounter(c, map[JobKey]struct{}{})
	c.mutex.Unlock()

	assert.Equal(t, 0, testutil.CollectAndCount(c.runDuration), "a job that is gone leaves no duration series")
	assert.Equal(t, 0, testutil.CollectAndCount(c.runStartLatency), "and no start latency series")
}
