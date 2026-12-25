package server

import (
	"log"
	"net/http"
)

// newStartupzHandler answers 503 until warm is closed, and 200 from then on.
//
// It is a latch and does not look at Dagster again: as a readiness probe it
// must not take a warmed-up pod out of the Service during a Dagster outage,
// which is when its last known state is wanted (#133). /healthz stays as it
// is for liveness, since a pod that is slow to warm up must not be killed.
func newStartupzHandler(warm <-chan struct{}) http.HandlerFunc {
	return func(w http.ResponseWriter, _ *http.Request) {
		status, body := http.StatusServiceUnavailable, `{"status":"STARTING"}`
		select {
		case <-warm:
			status, body = http.StatusOK, `{"status":"STARTED"}`
		default:
		}

		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(status)
		if _, err := w.Write([]byte(body)); err != nil {
			log.Printf("Failed to write startupz response: %v", err)
		}
	}
}
