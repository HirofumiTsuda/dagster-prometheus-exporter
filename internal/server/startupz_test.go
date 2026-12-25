package server

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/HirofumiTsuda/dagster-prometheus-exporter/internal/collector"
	"github.com/HirofumiTsuda/dagster-prometheus-exporter/internal/config"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func startupzStatus(warm <-chan struct{}) (int, string) {
	rec := httptest.NewRecorder()
	newStartupzHandler(warm).ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/startupz", nil))
	return rec.Code, rec.Body.String()
}

func TestStartupzIsUnavailableUntilWarmAndOKAfter(t *testing.T) {
	warm := make(chan struct{})

	code, body := startupzStatus(warm)
	assert.Equal(t, http.StatusServiceUnavailable, code)
	assert.JSONEq(t, `{"status":"STARTING"}`, body)

	close(warm)

	code, body = startupzStatus(warm)
	assert.Equal(t, http.StatusOK, code)
	assert.JSONEq(t, `{"status":"STARTED"}`, body)
}

func isClosed(ch <-chan struct{}) bool {
	select {
	case <-ch:
		return true
	default:
		return false
	}
}

func allSchedules(timeout time.Duration) map[string]config.CollectorSchedule {
	schedules := map[string]config.CollectorSchedule{}
	for _, name := range config.CollectorNames {
		schedules[name] = config.CollectorSchedule{Interval: time.Hour, Timeout: timeout}
	}
	return schedules
}

func TestStartScrapeIsNotWarmWhileAFirstScrapeIsStillRunning(t *testing.T) {
	unblock := make(chan struct{})
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		w.Header().Set("Content-Type", "application/json")
		switch {
		case strings.Contains(string(body), "repositoriesOrError"):
			_, _ = w.Write([]byte(rosterWithOneJob))
		case strings.Contains(string(body), "GetAssetChecks"):
			<-unblock
		default:
			_, _ = w.Write([]byte(`{"data": {"runsOrError": {"__typename": "Runs", "results": []}}}`))
		}
	}))
	defer ts.Close()

	c := collector.NewDagsterCollector(t.Context(), testCollectorOptions(ts.URL))
	warm := make(chan struct{})
	go startScrape(t.Context(), c, allSchedules(time.Minute), warm)

	assert.Never(t, func() bool { return isClosed(warm) }, 300*time.Millisecond, 10*time.Millisecond)

	close(unblock)
	require.Eventually(t, func() bool { return isClosed(warm) }, 2*time.Second, 5*time.Millisecond)
}

// A pod that starts during a Dagster outage must still become ready.
func TestStartScrapeIsWarmWhenEveryFirstScrapeFails(t *testing.T) {
	unblock := make(chan struct{})
	ts := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		<-unblock
	}))
	// unblock is closed first: Close waits for the handlers to return.
	defer ts.Close()
	defer close(unblock)

	c := collector.NewDagsterCollector(t.Context(), testCollectorOptions(ts.URL))
	warm := make(chan struct{})
	go startScrape(t.Context(), c, allSchedules(50*time.Millisecond), warm)

	require.Eventually(t, func() bool { return isClosed(warm) }, 2*time.Second, 5*time.Millisecond)
}
