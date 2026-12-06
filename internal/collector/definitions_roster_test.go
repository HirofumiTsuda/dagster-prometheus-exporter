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

func TestBuildKnownJobs(t *testing.T) {
	var resp GraphQLDefinitionsRosterResponse
	require.NoError(t, json.Unmarshal([]byte(`{
		"data": {
			"repositoriesOrError": {
				"__typename": "RepositoryConnection",
				"nodes": [
					{
						"name": "repo_a", "location": {"name": "loc_a"},
						"jobs": [{"name": "job_1"}, {"name": "job_2"}],
						"schedules": []
					},
					{
						"name": "repo_b", "location": {"name": "loc_b"},
						"jobs": [{"name": "job_1"}],
						"schedules": []
					}
				]
			}
		}
	}`), &resp))

	known := buildKnownJobs(&resp)

	assert.Len(t, known, 3, "job_1 in two different locations should be two distinct entries")
	assert.Contains(t, known, JobKey{JobName: "job_1", LocationName: "loc_a"})
	assert.Contains(t, known, JobKey{JobName: "job_2", LocationName: "loc_a"})
	assert.Contains(t, known, JobKey{JobName: "job_1", LocationName: "loc_b"})
}

func TestCollectDefinitionsRosterSeedsAndPrunesJobs(t *testing.T) {
	call := 0
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		call++
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)

		body := `{
			"data": {
				"repositoriesOrError": {
					"__typename": "RepositoryConnection",
					"nodes": [
						{"name": "repo", "location": {"name": "loc_a"}, "jobs": [{"name": "job_a"}], "schedules": []}
					]
				}
			}
		}`
		if call > 1 {
			body = `{
				"data": {
					"repositoriesOrError": {
						"__typename": "RepositoryConnection",
						"nodes": []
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

	c := NewDagsterCollector(t.Context(), ts.URL, "", time.Hour, time.Hour, 500, 5*time.Minute)

	require.NoError(t, CollectDefinitionsRoster(t.Context(), c))
	assert.Contains(t, c.knownJobs, JobKey{JobName: "job_a", LocationName: "loc_a"})

	metric, err := c.completedRunsCounter.GetMetricWithLabelValues("job_a", "loc_a", "success")
	require.NoError(t, err)
	assert.Equal(t, float64(0), testutil.ToFloat64(metric))

	require.NoError(t, CollectDefinitionsRoster(t.Context(), c))
	assert.NotContains(t, c.knownJobs, JobKey{JobName: "job_a", LocationName: "loc_a"})
}

func TestRetainedJobsHoldsBackAJobUntilItsAbsenceIsConclusive(t *testing.T) {
	key := JobKey{JobName: "job_a", LocationName: "loc_a"}
	empty := map[JobKey]struct{}{}

	t.Run("a job in a code location that is failing to load is never pruned", func(t *testing.T) {
		c := NewDagsterCollector(t.Context(), "http://example.invalid", "", time.Hour, time.Hour, 500, 5*time.Minute)
		c.trackedCompletedRunKeys[key] = struct{}{}
		c.lastRunStatus[key] = lastRunEntry{status: "SUCCESS", endTime: 100}
		c.codeLocationLoadError = map[string]bool{"loc_a": true}

		for range jobAbsenceGraceScrapes + 5 {
			assert.Contains(t, retainedJobs(c, empty), key)
		}
	})

	t.Run("a job that just disappears is pruned once the grace period runs out", func(t *testing.T) {
		c := NewDagsterCollector(t.Context(), "http://example.invalid", "", time.Hour, time.Hour, 500, 5*time.Minute)
		c.trackedCompletedRunKeys[key] = struct{}{}

		for range jobAbsenceGraceScrapes - 1 {
			assert.Contains(t, retainedJobs(c, empty), key)
		}
		assert.NotContains(t, retainedJobs(c, empty), key)
	})

	t.Run("a job that comes back starts its grace period over", func(t *testing.T) {
		c := NewDagsterCollector(t.Context(), "http://example.invalid", "", time.Hour, time.Hour, 500, 5*time.Minute)
		c.trackedCompletedRunKeys[key] = struct{}{}
		known := map[JobKey]struct{}{key: {}}

		for range jobAbsenceGraceScrapes - 1 {
			retainedJobs(c, empty)
		}
		retainedJobs(c, known)

		for range jobAbsenceGraceScrapes - 1 {
			assert.Contains(t, retainedJobs(c, empty), key)
		}
	})
}

// A code location that fails to load is omitted from repositoriesOrError
// rather than reported as an error, so its jobs look deleted. Pruning them
// resets dagster_completed_runs_total to 0 (a counter reset Prometheus reads
// as a restart) and drops dagster_last_run_info for exactly the jobs whose
// deploy just broke.
func TestCollectDefinitionsRosterKeepsCountersWhenACodeLocationBreaks(t *testing.T) {
	roster := `{
		"data": {
			"repositoriesOrError": {
				"__typename": "RepositoryConnection",
				"nodes": [
					{"name": "repo", "location": {"name": "loc_a"}, "jobs": [{"name": "job_a"}], "schedules": []}
				]
			}
		}
	}`
	broken := `{
		"data": {
			"repositoriesOrError": {"__typename": "RepositoryConnection", "nodes": []}
		}
	}`

	body := roster
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, err := w.Write([]byte(body))
		require.NoError(t, err)
	}))
	defer ts.Close()

	c := NewDagsterCollector(t.Context(), ts.URL, "", time.Hour, time.Hour, 500, 5*time.Minute)
	c.SetJobTagLabels(map[string]string{"owner": "tag_owner"})
	require.NoError(t, CollectDefinitionsRoster(t.Context(), c))

	key := JobKey{JobName: "job_a", LocationName: "loc_a"}
	c.completedRunsCounter.WithLabelValues("job_a", "loc_a", "success").Inc()
	c.lastRunStatus[key] = lastRunEntry{status: "SUCCESS", endTime: 100}

	body = broken
	c.codeLocationLoadError = map[string]bool{"loc_a": true}
	for range jobAbsenceGraceScrapes + 5 {
		require.NoError(t, CollectDefinitionsRoster(t.Context(), c))
	}

	metric, err := c.completedRunsCounter.GetMetricWithLabelValues("job_a", "loc_a", "success")
	require.NoError(t, err)
	assert.Equal(t, float64(1), testutil.ToFloat64(metric),
		"a broken code location must not reset the job's completed-run counter")
	assert.Contains(t, c.lastRunStatus, key,
		"a broken code location must not silence the job's last-run status")
	assert.Contains(t, c.jobTags, key,
		"a broken code location must not drop the job's tags out of alerts joined on them")
	assert.Contains(t, c.jobAutomation, key,
		"a broken code location must not drop the job out of alerts scoped to automated jobs")

	// The location loads again, this time genuinely without job_a.
	c.codeLocationLoadError = map[string]bool{"loc_a": false}
	for range jobAbsenceGraceScrapes {
		require.NoError(t, CollectDefinitionsRoster(t.Context(), c))
	}

	assert.NotContains(t, c.trackedCompletedRunKeys, key)
	assert.NotContains(t, c.lastRunStatus, key)
	assert.NotContains(t, c.jobTags, key)
	assert.NotContains(t, c.jobAutomation, key)
}

// A job that stays in the roster is also retained, so this checks that a new
// roster's values replace the old ones instead of the old ones being kept.
func TestCollectDefinitionsRosterReplacesTheValuesOfAJobStillInTheRoster(t *testing.T) {
	roster := func(owner, scheduleStatus string) string {
		return fmt.Sprintf(`{"data": {"repositoriesOrError": {"__typename": "RepositoryConnection", "nodes": [{
			"name": "repo", "location": {"name": "loc_a"},
			"jobs": [{"name": "job_a", "tags": [{"key": "owner", "value": %q}]}],
			"schedules": [{"name": "sched_a", "pipelineName": "job_a", "scheduleState": {"status": %q, "ticks": []}}],
			"sensors": []
		}]}}}`, owner, scheduleStatus)
	}
	responses := []string{roster("team_a", "RUNNING"), roster("team_b", "STOPPED")}
	call := 0
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, err := w.Write([]byte(responses[call]))
		assert.NoError(t, err)
		call++
	}))
	defer ts.Close()

	c := NewDagsterCollector(t.Context(), ts.URL, "", time.Hour, time.Hour, 500, 5*time.Minute)
	c.SetJobTagLabels(map[string]string{"owner": "tag_owner"})

	require.NoError(t, CollectDefinitionsRoster(t.Context(), c))
	require.NoError(t, CollectDefinitionsRoster(t.Context(), c))

	assert.Equal(t, map[string]float64{"job_name=job_a,location=loc_a": 0},
		gaugeValues(t, c, "dagster_job_automation_running"),
		"the schedule was switched off")
	assert.Equal(t, map[string]float64{"job_name=job_a,location=loc_a,tag_owner=team_b": 1},
		gaugeValues(t, c, "dagster_job_tags"),
		"the owner tag changed")
}

func TestCollectDefinitionsRosterReturnsErrorOnServerError(t *testing.T) {
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer ts.Close()

	c := NewDagsterCollector(t.Context(), ts.URL, "", time.Hour, time.Hour, 500, 5*time.Minute)

	assert.Error(t, CollectDefinitionsRoster(t.Context(), c))
}

func TestCollectDefinitionsRosterTracksScheduleStatusAndLastTick(t *testing.T) {
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, err := w.Write([]byte(`{
			"data": {
				"repositoriesOrError": {
					"__typename": "RepositoryConnection",
					"nodes": [
						{
							"name": "repo",
							"location": {"name": "loc_a"},
							"jobs": [],
							"schedules": [
								{
									"name": "my_schedule",
									"cronSchedule": "* * * * *",
									"scheduleState": {
										"status": "RUNNING",
										"ticks": [
											{"status": "SUCCESS", "timestamp": 200},
											{"status": "FAILURE", "timestamp": 100}
										]
									}
								},
								{
									"name": "never_ticked_schedule",
									"cronSchedule": "* * * * *",
									"scheduleState": {
										"status": "STOPPED",
										"ticks": []
									}
								}
							]
						}
					]
				}
			}
		}`))
		require.NoError(t, err)
	}))
	defer ts.Close()

	c := NewDagsterCollector(t.Context(), ts.URL, "", time.Hour, time.Hour, 500, 5*time.Minute)
	require.NoError(t, CollectDefinitionsRoster(t.Context(), c))

	tickedKey := ScheduleKey{ScheduleName: "my_schedule", LocationName: "loc_a"}
	assert.Equal(t, "RUNNING", c.scheduleStatus[tickedKey])
	// ticks(limit: 1) already returns only the newest tick (SUCCESS@200),
	// not the older FAILURE@100 — this just checks that entry made it through.
	assert.Equal(t, "SUCCESS", c.scheduleTickStatus[tickedKey].status)

	neverTickedKey := ScheduleKey{ScheduleName: "never_ticked_schedule", LocationName: "loc_a"}
	assert.Equal(t, "STOPPED", c.scheduleStatus[neverTickedKey])
	assert.NotContains(t, c.scheduleTickStatus, neverTickedKey,
		"a schedule that has never ticked should have no tick-status entry, not a seeded zero value")

	statusCh := make(chan prometheus.Metric, 8)
	go func() {
		reflectScheduleStatus(c, statusCh)
		close(statusCh)
	}()
	statusValues := make(map[string]string)
	for m := range statusCh {
		var dm dto.Metric
		require.NoError(t, m.Write(&dm))
		var name, status string
		for _, l := range dm.GetLabel() {
			switch l.GetName() {
			case "schedule_name":
				name = l.GetValue()
			case "status":
				status = l.GetValue()
			}
		}
		statusValues[name] = status
		assert.Equal(t, float64(1), dm.GetGauge().GetValue())
	}
	assert.Equal(t, "running", statusValues["my_schedule"])
	assert.Equal(t, "stopped", statusValues["never_ticked_schedule"])

	tickCh := make(chan prometheus.Metric, 8)
	go func() {
		reflectScheduleTickStatus(c, tickCh)
		close(tickCh)
	}()
	var tickMetrics []prometheus.Metric
	for m := range tickCh {
		tickMetrics = append(tickMetrics, m)
	}
	// Two series per ticked schedule: the status, and the timestamp that makes
	// "this schedule stopped ticking" detectable.
	require.Len(t, tickMetrics, 2, "the schedule that has ticked should produce a status and a timestamp series")

	var status, timestamp *dto.Metric
	for _, m := range tickMetrics {
		var dm dto.Metric
		require.NoError(t, m.Write(&dm))
		if strings.Contains(m.Desc().String(), "dagster_schedule_last_tick_timestamp_seconds") {
			timestamp = &dm
		} else {
			status = &dm
		}
	}
	require.NotNil(t, status)
	require.NotNil(t, timestamp)

	assert.Equal(t, float64(1), status.GetGauge().GetValue())
	labels := make(map[string]string)
	for _, l := range status.GetLabel() {
		labels[l.GetName()] = l.GetValue()
	}
	assert.Equal(t, "my_schedule", labels["schedule_name"])
	assert.Equal(t, "loc_a", labels["location"])
	assert.Equal(t, "success", labels["status"])

	// The newest tick is SUCCESS@200; the older FAILURE@100 must not win.
	assert.Equal(t, float64(200), timestamp.GetGauge().GetValue())
	tsLabels := make(map[string]string)
	for _, l := range timestamp.GetLabel() {
		tsLabels[l.GetName()] = l.GetValue()
	}
	assert.Equal(t, "my_schedule", tsLabels["schedule_name"])
	assert.Equal(t, "loc_a", tsLabels["location"])
	assert.NotContains(t, tsLabels, "status",
		"the timestamp carries the information in its value; a status label would churn the series")
}

// The tick metrics must still be reported when Dagster's batch loader would
// return an empty list. The other tests here can't catch that, because their
// mocks hand back ticks regardless of what was asked.
//
// This server mimics the affected resolver: ticks come back only if the query
// carried a time bound.
func TestCollectDefinitionsRosterAsksForTicksInAWayDagsterAnswers(t *testing.T) {
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req GraphQLRequest
		require.NoError(t, json.NewDecoder(r.Body).Decode(&req))

		// Comments in the query mention afterTimestamp by name, so match on
		// the argument itself rather than the word appearing anywhere.
		var args strings.Builder
		for line := range strings.SplitSeq(req.Query, "\n") {
			if !strings.HasPrefix(strings.TrimSpace(line), "#") {
				args.WriteString(line)
			}
		}
		bounded := strings.Contains(args.String(), "afterTimestamp:") || strings.Contains(args.String(), "dayRange:")

		ticks := "[]"
		if bounded {
			ticks = `[{"status": "SUCCESS", "timestamp": 200}]`
		}

		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, err := w.Write([]byte(`{
			"data": {
				"repositoriesOrError": {
					"__typename": "RepositoryConnection",
					"nodes": [
						{
							"name": "repo", "location": {"name": "loc_a"}, "jobs": [],
							"schedules": [{"name": "sched_a", "cronSchedule": "* * * * *", "scheduleState": {"status": "RUNNING", "ticks": ` + ticks + `}}],
							"sensors": [{"name": "sensor_a", "sensorState": {"status": "RUNNING", "ticks": ` + ticks + `}}]
						}
					]
				}
			}
		}`))
		assert.NoError(t, err)
	}))
	defer ts.Close()

	c := NewDagsterCollector(t.Context(), ts.URL, "", time.Hour, time.Hour, 500, 5*time.Minute)
	require.NoError(t, CollectDefinitionsRoster(t.Context(), c))

	assert.Contains(t, c.scheduleTickStatus, ScheduleKey{ScheduleName: "sched_a", LocationName: "loc_a"},
		"the roster query must ask for ticks in a way Dagster actually answers; a bare limit returns nothing")
	assert.Contains(t, c.sensorTickStatus, SensorKey{SensorName: "sensor_a", LocationName: "loc_a"})
}

func TestCollectDefinitionsRosterDoesNotSeedCompletedRunsWhenItIsTurnedOff(t *testing.T) {
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"data": {"repositoriesOrError": {"__typename": "RepositoryConnection",
			"nodes": [{"name": "repo", "location": {"name": "loc_a"}, "jobs": [{"name": "job_a"}], "schedules": []}]}}}`))
	}))
	defer ts.Close()

	c := NewDagsterCollector(t.Context(), ts.URL, "", time.Hour, time.Hour, 500, 5*time.Minute)
	c.DisableCompletedRuns()

	require.NoError(t, CollectDefinitionsRoster(t.Context(), c))
	assert.Contains(t, c.knownJobs, JobKey{JobName: "job_a", LocationName: "loc_a"}, "the roster itself still runs")
	assert.Zero(t, testutil.CollectAndCount(c.completedRunsCounter),
		"a counter at 0 for every job would read as no failed runs, not as not collected")
}
