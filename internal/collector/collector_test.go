package collector

import (
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/assert"
)

func TestDagsterCollectorDescribeAndCollect(t *testing.T) {
	c := NewDagsterCollector(t.Context(), testOptions("http://example.invalid"))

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
	// scheduleTickTimestampDesc, scheduleDueTimestampDesc, sensorStatusDesc, sensorTickStatusDesc,
	// sensorTickTimestampDesc, daemonHealthyDesc, daemonLastHeartbeatDesc,
	// agentsDesc, agentLastHeartbeatDesc, assetStaleStatusDesc, assetLastMaterializationStatusDesc,
	// assetLastMaterializationTimestampDesc, assetCheckStatusDesc, backfillsDesc, backfillOldestActiveDesc, assetMetadataValueDesc, assetMetadataTimestampDesc, opPoolActiveSlotsDesc,
	// opPoolAssignedStepsDesc, opPoolPendingStepsDesc, opPoolLimitDesc,
	// runQueueMaxConcurrentRunsDesc, autoMaterializePausedDesc,
	// jobTagsDesc, jobAutomationDesc, plus one each from completedRunsCounter,
	// scrapeErrorsCounter, graphQLRequestDuration and graphQLRequestErrors, and two
	// more from completedRunsDescs: runDuration and runStartLatency.
	assert.Equal(t, 43, descCount)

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
