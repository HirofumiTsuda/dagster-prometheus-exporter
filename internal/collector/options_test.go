package collector

import "time"

// testOptions is what most tests build a collector from: the endpoint is the
// only thing that differs between them. A test that is about another setting
// changes that field on the result.
func testOptions(endpoint string) Options {
	return Options{
		Endpoint:                     endpoint,
		LookbackWindow:               time.Hour,
		CacheTTL:                     time.Hour,
		RunsPageSize:                 500,
		RunsUpdatedAfterSafetyMargin: 5 * time.Minute,
	}
}
