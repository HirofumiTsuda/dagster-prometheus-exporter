package collector

import (
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/assert"
)

func TestDagsterCollectorDescribeAndCollect(t *testing.T) {
	c := NewDagsterCollector(t.Context(), "http://example.invalid", "", time.Hour, time.Hour, 500, 5*time.Minute)

	descCh := make(chan *prometheus.Desc, 32)
	go func() {
		c.Describe(descCh)
		close(descCh)
	}()
	var descCount int
	for range descCh {
		descCount++
	}
	// activeRunsDesc, lastRunStatusDesc, scrapeDurationDesc, lastScrapeSuccessDesc,
	// codeLocationLoadErrorDesc, lastRunDurationDesc, lastRunEndTimestampDesc,
	// lastSuccessTimestampDesc, activeRunDurationDesc,
	// concurrencyKeyBacklogDesc, scheduleStatusDesc, scheduleTickStatusDesc,
	// scheduleTickTimestampDesc, sensorStatusDesc, sensorTickStatusDesc,
	// sensorTickTimestampDesc, daemonHealthyDesc, daemonLastHeartbeatDesc,
	// agentsDesc, agentLastHeartbeatDesc, assetStaleStatusDesc, assetLastMaterializationStatusDesc,
	// assetLastMaterializationTimestampDesc, assetCheckStatusDesc, backfillsDesc, backfillOldestActiveDesc, assetMetadataValueDesc, assetMetadataTimestampDesc, opPoolActiveSlotsDesc,
	// opPoolAssignedStepsDesc, opPoolPendingStepsDesc, opPoolLimitDesc,
	// runQueueMaxConcurrentRunsDesc, autoMaterializePausedDesc,
	// jobTagsDesc, jobAutomationDesc, plus one each from completedRunsCounter,
	// scrapeErrorsCounter and graphQLRequestDuration.
	assert.Equal(t, 39, descCount)

	c.RecordScrapeResult("active_runs", 10*time.Millisecond, nil)

	metricCh := make(chan prometheus.Metric, 16)
	go func() {
		c.Collect(metricCh)
		close(metricCh)
	}()
	var metricCount int
	for range metricCh {
		metricCount++
	}
	assert.Positive(t, metricCount)
}
