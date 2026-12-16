package server

import (
	"time"

	"github.com/HirofumiTsuda/dagster-prometheus-exporter/internal/collector"
)

// testCollectorOptions is what the server tests build a collector from. It
// matches the one in the collector package's tests.
func testCollectorOptions(endpoint string) collector.Options {
	return collector.Options{
		Endpoint:                     endpoint,
		LookbackWindow:               time.Hour,
		CacheTTL:                     time.Hour,
		RunsPageSize:                 500,
		RunsUpdatedAfterSafetyMargin: 5 * time.Minute,
	}
}
