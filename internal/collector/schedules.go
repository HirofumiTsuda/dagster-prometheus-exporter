package collector

import (
	"strings"

	"github.com/prometheus/client_golang/prometheus"
)

type ScheduleKey struct {
	ScheduleName string
	LocationName string
}

// scheduleTickEntry tracks a schedule's most recently observed tick, for
// dagster_schedule_last_tick_status and
// dagster_schedule_last_tick_timestamp_seconds. ticks(limit: 1,
// afterTimestamp: 1) already returns newest-first, so timestamp is not used
// to pick the entry — it is reported as its own metric, because the status
// alone can't distinguish a schedule that is still ticking from one that
// stopped.
type scheduleTickEntry struct {
	status    string
	timestamp float64
}

// buildScheduleState extracts each schedule's enabled/disabled status and
// most recent tick from a definitions-roster response. Pulled out of
// CollectDefinitionsRoster as its own pure function so it can be
// unit-tested directly, without an HTTP mock.
func buildScheduleState(resp *GraphQLDefinitionsRosterResponse) (map[ScheduleKey]string, map[ScheduleKey]scheduleTickEntry) {
	status := make(map[ScheduleKey]string)
	tickStatus := make(map[ScheduleKey]scheduleTickEntry)

	for _, repo := range resp.Data.RepositoriesOrError.Nodes {
		for _, schedule := range repo.Schedules {
			key := ScheduleKey{ScheduleName: schedule.Name, LocationName: repo.Location.Name}
			status[key] = schedule.ScheduleState.Status

			// ticks(limit: 1, afterTimestamp: 1) returns the single most recent tick, newest
			// first; a schedule that has never fired yet returns an empty
			// list, and simply has no entry here (no seeded value — same
			// rationale as dagster_last_run_info for a job that's never run).
			if len(schedule.ScheduleState.Ticks) > 0 {
				tick := schedule.ScheduleState.Ticks[0]
				tickStatus[key] = scheduleTickEntry{status: tick.Status, timestamp: tick.Timestamp}
			}
		}
	}

	return status, tickStatus
}

// buildScheduleDue finds, for each running schedule, the latest time at or
// before now at which its cron was due.
//
// A time before the schedule was turned on is left out: the schedule owes no
// tick for it, and comparing it with the last tick from before it was turned
// off would call a just restarted schedule late.
func buildScheduleDue(resp *GraphQLDefinitionsRosterResponse, now float64) map[ScheduleKey]float64 {
	due := make(map[ScheduleKey]float64)
	for _, repo := range resp.Data.RepositoriesOrError.Nodes {
		for _, schedule := range repo.Schedules {
			if schedule.ScheduleState.Status != "RUNNING" {
				continue
			}
			var last float64
			for _, timestamp := range schedule.PotentialTickTimestamps {
				if timestamp <= now && timestamp > last {
					last = timestamp
				}
			}
			data := schedule.ScheduleState.TypeSpecificData
			if last == 0 || data != nil && data.StartTimestamp != nil && last < *data.StartTimestamp {
				continue
			}
			due[ScheduleKey{ScheduleName: schedule.Name, LocationName: repo.Location.Name}] = last
		}
	}
	return due
}

func reflectScheduleDue(c *DagsterCollector, ch chan<- prometheus.Metric) {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	for key, timestamp := range c.scheduleDue {
		ch <- prometheus.MustNewConstMetric(c.scheduleDueTimestampDesc, prometheus.GaugeValue, timestamp, key.ScheduleName, key.LocationName)
	}
}

// reflectScheduleStatus emits dagster_schedule_status: whether a schedule
// is currently turned on (RUNNING) or off (STOPPED) in Dagster. This is
// refetched in full on every scrape (unlike dagster_last_run_info, which
// persists across scrapes to survive completed-runs' lookback window), so
// c.scheduleStatus is simply replaced wholesale each time rather than
// merged — a removed schedule just isn't in the map anymore.
func reflectScheduleStatus(c *DagsterCollector, ch chan<- prometheus.Metric) {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	for key, status := range c.scheduleStatus {
		ch <- prometheus.MustNewConstMetric(
			c.scheduleStatusDesc,
			prometheus.GaugeValue,
			1,
			key.ScheduleName,
			key.LocationName,
			strings.ToLower(status),
		)
	}
}

// reflectScheduleTickStatus emits dagster_schedule_last_tick_status and
// dagster_schedule_last_tick_timestamp_seconds for every schedule that has
// ticked at least once. Same "no seeded value until the first observation"
// behavior as dagster_last_run_info, and the same single-pass reasoning as
// reflectLastRun: both come from one entry.
//
// The timestamp is what makes "this schedule stopped ticking" detectable at
// all. The status metric alone stays frozen at the last observed outcome, so
// a schedule that quietly stops firing keeps reporting success forever.
func reflectScheduleTickStatus(c *DagsterCollector, ch chan<- prometheus.Metric) {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	for key, entry := range c.scheduleTickStatus {
		ch <- prometheus.MustNewConstMetric(
			c.scheduleTickStatusDesc,
			prometheus.GaugeValue,
			1,
			key.ScheduleName,
			key.LocationName,
			strings.ToLower(entry.status),
		)
		ch <- prometheus.MustNewConstMetric(
			c.scheduleTickTimestampDesc,
			prometheus.GaugeValue,
			entry.timestamp,
			key.ScheduleName,
			key.LocationName,
		)
	}
}

// schedulesDescs holds the metric descriptors that schedules.go exports.
type schedulesDescs struct {
	scheduleStatusDesc        *prometheus.Desc
	scheduleTickStatusDesc    *prometheus.Desc
	scheduleTickTimestampDesc *prometheus.Desc
	scheduleDueTimestampDesc  *prometheus.Desc
}

func newSchedulesDescs() schedulesDescs {
	return schedulesDescs{
		scheduleStatusDesc: prometheus.NewDesc(
			"dagster_schedule_status",
			"Whether a schedule is currently turned on (value is always 1; status is carried in the status label, one of running/stopped)",
			[]string{"schedule_name", "location", "status"},
			nil,
		),
		scheduleTickStatusDesc: prometheus.NewDesc(
			"dagster_schedule_last_tick_status",
			"Status of a schedule's most recent tick (value is always 1; status is carried in the status label, one of started/skipped/success/failure)",
			[]string{"schedule_name", "location", "status"},
			nil,
		),
		scheduleTickTimestampDesc: prometheus.NewDesc(
			"dagster_schedule_last_tick_timestamp_seconds",
			"Unix timestamp of a schedule's most recent tick. Exported as a timestamp rather than an age so staleness is computed at query time (time() - metric), not frozen at scrape time",
			[]string{"schedule_name", "location"},
			nil,
		),
		scheduleDueTimestampDesc: prometheus.NewDesc(
			"dagster_schedule_last_due_timestamp_seconds",
			"Unix timestamp of the latest time at which a running schedule's cron was due, computed by Dagster. A value newer than dagster_schedule_last_tick_timestamp_seconds that stays so means the schedule did not tick. Absent for a stopped schedule, and until the first due time after it is turned on",
			[]string{"schedule_name", "location"},
			nil,
		),
	}
}

func (d schedulesDescs) describe(ch chan<- *prometheus.Desc) {
	ch <- d.scheduleStatusDesc
	ch <- d.scheduleTickStatusDesc
	ch <- d.scheduleTickTimestampDesc
	ch <- d.scheduleDueTimestampDesc
}
