package collector

import (
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestBuildScheduleState(t *testing.T) {
	var resp GraphQLDefinitionsRosterResponse
	require.NoError(t, json.Unmarshal([]byte(`{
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
								"name": "ticked_schedule",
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
								"scheduleState": {"status": "STOPPED", "ticks": []}
							}
						]
					}
				]
			}
		}
	}`), &resp))

	status, tickStatus := buildScheduleState(&resp)

	tickedKey := ScheduleKey{ScheduleName: "ticked_schedule", LocationName: "loc_a"}
	assert.Equal(t, "RUNNING", status[tickedKey])
	// ticks[0] (newest) should win, not ticks[1].
	assert.Equal(t, "SUCCESS", tickStatus[tickedKey].status)
	assert.Equal(t, float64(200), tickStatus[tickedKey].timestamp)

	neverTickedKey := ScheduleKey{ScheduleName: "never_ticked_schedule", LocationName: "loc_a"}
	assert.Equal(t, "STOPPED", status[neverTickedKey])
	assert.NotContains(t, tickStatus, neverTickedKey,
		"a schedule with an empty ticks list should have no tick-status entry, not a seeded zero value")
}

func TestBuildScheduleDue(t *testing.T) {
	var resp GraphQLDefinitionsRosterResponse
	require.NoError(t, json.Unmarshal([]byte(`{"data": {"repositoriesOrError": {"nodes": [{"location": {"name": "loc"}, "schedules": [
		{"name": "running", "potentialTickTimestamps": [940, 1000, 1060],
		 "scheduleState": {"status": "RUNNING", "typeSpecificData": {"startTimestamp": 500}}},
		{"name": "restarted", "potentialTickTimestamps": [1000, 1060],
		 "scheduleState": {"status": "RUNNING", "typeSpecificData": {"startTimestamp": 1010}}},
		{"name": "stopped", "potentialTickTimestamps": [1000], "scheduleState": {"status": "STOPPED"}},
		{"name": "not_due_yet", "potentialTickTimestamps": [1060], "scheduleState": {"status": "RUNNING"}},
		{"name": "no_start_time", "potentialTickTimestamps": [1020], "scheduleState": {"status": "RUNNING"}}
	]}]}}}`), &resp))

	due := buildScheduleDue(&resp, 1020)

	assert.Equal(t, map[ScheduleKey]float64{
		{ScheduleName: "running", LocationName: "loc"}:       1000,
		{ScheduleName: "no_start_time", LocationName: "loc"}: 1020,
	}, due)
}
