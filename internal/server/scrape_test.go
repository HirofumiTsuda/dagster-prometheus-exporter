package server

import (
	"context"
	"github.com/HirofumiTsuda/dagster-prometheus-exporter/internal/collector"
	"github.com/HirofumiTsuda/dagster-prometheus-exporter/internal/config"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	dto "github.com/prometheus/client_model/go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestScrapeDagsterHonorsContextTimeoutWhenRunningConcurrently(t *testing.T) {
	unblock := make(chan struct{})

	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// Never respond in time. Every collector scrapeDagster spawns hits
		// this same endpoint concurrently, so this also proves ctx
		// cancellation is honored by every one of them at once, not just
		// the first.
		<-unblock
	}))
	// unblock must be closed before ts.Close(), since Close() waits for the
	// in-flight handlers above to return.
	defer ts.Close()
	defer close(unblock)

	c := collector.NewDagsterCollector(t.Context(), ts.URL, "", time.Hour, time.Hour, 500, 5*time.Minute)

	const ctxTimeout = 50 * time.Millisecond
	ctx, cancel := context.WithTimeout(t.Context(), ctxTimeout)
	defer cancel()

	// scrapeDagster itself would hang forever if ctx cancellation weren't
	// honored, so it's called in its own goroutine and raced against a
	// bound here — a direct call + elapsed-time assertion can't catch that,
	// since a hang would never reach the assertion at all. The bound is a
	// generous multiple of ctxTimeout rather than an unrelated fixed value,
	// so it scales with whatever timeout the test above it uses.
	done := make(chan struct{})
	go func() {
		scrapeDagster(ctx, c)
		close(done)
	}()

	select {
	case <-done:
		// Expected: scrapeDagster returned once ctx timed out.
	case <-time.After(20 * ctxTimeout):
		t.Fatal("scrapeDagster did not return after its context timed out; a collector is not honoring ctx cancellation")
	}
}

func TestScrapeDagsterRecordsSelfHealthMetrics(t *testing.T) {
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, err := w.Write([]byte(`{
			"data": {
				"runsOrError": {"__typename": "Runs", "results": []},
				"repositoriesOrError": {"__typename": "RepositoryConnection", "nodes": []}
			}
		}`))
		require.NoError(t, err)
	}))
	defer ts.Close()

	c := collector.NewDagsterCollector(t.Context(), ts.URL, "", time.Hour, time.Hour, 500, 5*time.Minute)
	scrapeDagster(t.Context(), c)

	ch := make(chan prometheus.Metric, 16)
	go func() {
		c.Collect(ch)
		close(ch)
	}()

	success := map[string]float64{}
	for m := range ch {
		if !strings.Contains(m.Desc().String(), "dagster_exporter_last_scrape_success") {
			continue
		}
		var dm dto.Metric
		require.NoError(t, m.Write(&dm))
		for _, l := range dm.GetLabel() {
			if l.GetName() == "collector" {
				success[l.GetValue()] = dm.GetGauge().GetValue()
			}
		}
	}

	for _, name := range []string{"definitions_roster", "active_runs", "completed_runs"} {
		assert.Equal(t, float64(1), success[name], "%s should report a successful scrape", name)
	}
}

func TestRunCollectorScrapesOnItsOwnIntervalUntilCancelled(t *testing.T) {
	var requests atomic.Int32
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		w.Header().Set("Content-Type", "application/json")
		_, err := w.Write([]byte(`{"data": {"runsOrError": {"__typename": "Runs", "results": []}}}`))
		require.NoError(t, err)
	}))
	defer ts.Close()

	c := collector.NewDagsterCollector(t.Context(), ts.URL, "", time.Hour, time.Hour, 500, 5*time.Minute)
	ctx, cancel := context.WithCancel(t.Context())

	done := make(chan struct{})
	go func() {
		runCollector(ctx, c, "active_runs", config.CollectorSchedule{Interval: 10 * time.Millisecond, Timeout: time.Second}, true)
		close(done)
	}()

	require.Eventually(t, func() bool { return requests.Load() >= 3 }, 2*time.Second, 5*time.Millisecond,
		"a collector with a short interval should scrape repeatedly, not once per global cycle")

	cancel()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("runCollector did not return after its context was cancelled")
	}
}

func TestStartScrapeKeepsAFastCollectorRunningWhileASlowOneIsStuck(t *testing.T) {
	var runsRequests atomic.Int32
	unblock := make(chan struct{})
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		w.Header().Set("Content-Type", "application/json")
		switch {
		case strings.Contains(string(body), "repositoriesOrError"):
			_, _ = w.Write([]byte(`{"data": {"repositoriesOrError": {"__typename": "RepositoryConnection", "nodes": []}}}`))
		case strings.Contains(string(body), "runsOrError"):
			runsRequests.Add(1)
			_, _ = w.Write([]byte(`{"data": {"runsOrError": {"__typename": "Runs", "results": []}}}`))
		default:
			<-unblock // every other collector hangs until the test is done
		}
	}))
	defer ts.Close()
	defer close(unblock)

	c := collector.NewDagsterCollector(t.Context(), ts.URL, "", time.Hour, time.Hour, 500, 5*time.Minute)
	schedules := map[string]config.CollectorSchedule{}
	for _, name := range config.CollectorNames {
		schedules[name] = config.CollectorSchedule{Interval: time.Hour, Timeout: time.Hour}
	}
	schedules["active_runs"] = config.CollectorSchedule{Interval: 10 * time.Millisecond, Timeout: time.Second}

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	go startScrape(ctx, c, schedules)

	require.Eventually(t, func() bool { return runsRequests.Load() >= 3 }, 2*time.Second, 5*time.Millisecond,
		"a stuck collector must not hold back the others")
}

const rosterWithOneJob = `{"data": {"repositoriesOrError": {"__typename": "RepositoryConnection",
	"nodes": [{"name": "repo", "location": {"name": "loc_a"}, "jobs": [{"name": "job_a"}], "schedules": [], "sensors": []}]}}}`

func TestStartScrapeFetchesTheRosterBeforeAnyOtherCollector(t *testing.T) {
	var mu sync.Mutex
	var order []string
	rosterDone := make(chan struct{})
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		w.Header().Set("Content-Type", "application/json")
		if strings.Contains(string(body), "repositoriesOrError") {
			time.Sleep(100 * time.Millisecond)
			mu.Lock()
			order = append(order, "roster")
			mu.Unlock()
			_, _ = w.Write([]byte(rosterWithOneJob))
			close(rosterDone)
			return
		}
		select {
		case <-rosterDone:
		default:
			mu.Lock()
			order = append(order, "other-before-roster")
			mu.Unlock()
		}
		_, _ = w.Write([]byte(`{"data": {"runsOrError": {"__typename": "Runs", "results": []}}}`))
	}))
	defer ts.Close()

	c := collector.NewDagsterCollector(t.Context(), ts.URL, "", time.Hour, time.Hour, 500, 5*time.Minute)
	schedules := map[string]config.CollectorSchedule{}
	for _, name := range config.CollectorNames {
		schedules[name] = config.CollectorSchedule{Interval: time.Hour, Timeout: 5 * time.Second}
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	go startScrape(ctx, c, schedules)

	require.Eventually(t, func() bool {
		mu.Lock()
		defer mu.Unlock()
		return len(order) > 0
	}, 2*time.Second, 5*time.Millisecond)
	<-rosterDone
	time.Sleep(200 * time.Millisecond)

	mu.Lock()
	defer mu.Unlock()
	assert.Equal(t, []string{"roster"}, order, "no other collector may query Dagster before the roster has been fetched, and the roster is fetched once")
}

func TestFirstScrapeReportsIdleJobsAsZeroActiveRuns(t *testing.T) {
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		w.Header().Set("Content-Type", "application/json")
		if strings.Contains(string(body), "repositoriesOrError") {
			_, _ = w.Write([]byte(rosterWithOneJob))
			return
		}
		_, _ = w.Write([]byte(`{"data": {"runsOrError": {"__typename": "Runs", "results": []}}}`))
	}))
	defer ts.Close()

	c := collector.NewDagsterCollector(t.Context(), ts.URL, "", time.Hour, time.Hour, 500, 5*time.Minute)
	schedules := map[string]config.CollectorSchedule{}
	for _, name := range config.CollectorNames {
		schedules[name] = config.CollectorSchedule{Interval: time.Hour, Timeout: 5 * time.Second}
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	go startScrape(ctx, c, schedules)

	require.Eventually(t, func() bool {
		return testutil.CollectAndCount(c, "dagster_active_runs") > 0
	}, 2*time.Second, 10*time.Millisecond, "dagster_active_runs should have series for the idle job after the first scrape, not only from the second")
}

func TestScheduledCollectorsLeavesOutTheDagsterPlusOnesWithoutASchedule(t *testing.T) {
	schedules := map[string]config.CollectorSchedule{}
	for _, name := range config.CollectorNames {
		schedules[name] = config.CollectorSchedule{Interval: time.Hour, Timeout: time.Hour}
	}
	assert.Equal(t, config.CollectorNames, scheduledCollectors(schedules),
		"a collector with no schedule must not be started")

	schedules["agents"] = config.CollectorSchedule{Interval: time.Hour, Timeout: time.Hour}
	assert.Equal(t, config.ActiveCollectorNames(true), scheduledCollectors(schedules))
}

func TestATurnedOffCollectorNeverRunsAndHasNoSelfHealthSeries(t *testing.T) {
	var assetCheckRequests, runsRequests atomic.Int32
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		w.Header().Set("Content-Type", "application/json")
		switch {
		case strings.Contains(string(body), "GetAssetChecks"):
			assetCheckRequests.Add(1)
		case strings.Contains(string(body), "repositoriesOrError"):
			_, _ = w.Write([]byte(rosterWithOneJob))
			return
		case strings.Contains(string(body), "runsOrError"):
			runsRequests.Add(1)
		}
		_, _ = w.Write([]byte(`{"data": {"runsOrError": {"__typename": "Runs", "results": []}}}`))
	}))
	defer ts.Close()

	cfg := &config.Config{
		DagsterGraphQLEndpoint:       ts.URL,
		LookbackWindow:               time.Hour,
		CacheTTL:                     time.Hour,
		RunsPageSize:                 500,
		RunsUpdatedAfterSafetyMargin: 5 * time.Minute,
		Collectors:                   map[string]config.CollectorSchedule{},
	}
	for _, name := range config.CollectorNames {
		if name != "asset_checks" {
			cfg.Collectors[name] = config.CollectorSchedule{Interval: 10 * time.Millisecond, Timeout: time.Second}
		}
	}

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	c := newDagsterCollector(ctx, cfg)

	selfHealth := func(name string) string {
		return `dagster_exporter_` + name + `{collector="asset_checks"}`
	}
	exposition := func() string {
		reg := prometheus.NewPedanticRegistry()
		require.NoError(t, reg.Register(c))
		families, err := reg.Gather()
		require.NoError(t, err)
		var b strings.Builder
		for _, f := range families {
			for _, m := range f.GetMetric() {
				for _, l := range m.GetLabel() {
					if l.GetName() == "collector" {
						b.WriteString(f.GetName() + `{collector="` + l.GetValue() + `"}` + "\n")
					}
				}
			}
		}
		return b.String()
	}

	before := exposition()
	assert.Contains(t, before, `dagster_exporter_scrape_errors_total{collector="active_runs"}`, "a running collector is seeded before its first scrape")
	assert.NotContains(t, before, `{collector="asset_checks"}`, "a turned-off collector is not seeded")

	go startScrape(ctx, c, cfg.Collectors)
	require.Eventually(t, func() bool { return runsRequests.Load() >= 3 }, 2*time.Second, 5*time.Millisecond)

	after := exposition()
	for _, name := range []string{"last_scrape_success", "scrape_duration_seconds", "scrape_errors_total"} {
		assert.NotContains(t, after, selfHealth(name))
	}
	assert.Contains(t, after, `dagster_exporter_last_scrape_success{collector="active_runs"}`)
	assert.Zero(t, assetCheckRequests.Load(), "a turned-off collector must never query Dagster")
}
