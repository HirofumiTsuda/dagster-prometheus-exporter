package collector

import (
	"context"
	"log"
	"time"
)

type JobKey struct {
	JobName      string
	LocationName string
}

// buildKnownJobs extracts the known-jobs set from a definitions-roster
// response. Pulled out of CollectDefinitionsRoster as its own pure function
// so it can be unit-tested directly, without an HTTP mock.
func buildKnownJobs(resp *GraphQLDefinitionsRosterResponse) map[JobKey]struct{} {
	known := make(map[JobKey]struct{})
	for _, repo := range resp.Data.RepositoriesOrError.Nodes {
		for _, job := range repo.Jobs {
			known[JobKey{JobName: job.Name, LocationName: repo.Location.Name}] = struct{}{}
		}
	}
	return known
}

// buildJobRepositories maps every job in a definitions-roster response to the
// name of the repository it belongs to.
func buildJobRepositories(resp *GraphQLDefinitionsRosterResponse) map[JobKey]string {
	repositories := make(map[JobKey]string)
	for _, repo := range resp.Data.RepositoriesOrError.Nodes {
		for _, job := range repo.Jobs {
			repositories[JobKey{JobName: job.Name, LocationName: repo.Location.Name}] = repo.Name
		}
	}
	return repositories
}

// CollectDefinitionsRoster fetches the full jobs+schedules+sensors roster
// in one GraphQL call (repositoriesOrError exposes all three as sibling
// fields on Repository) and updates every piece of exporter state derived
// from "what currently exists": known jobs (for completed-run
// counter/last-run-status pruning/seeding, unchanged from before
// schedules/sensors were added), known schedules with their current
// enabled/disabled status and most recent tick (see buildScheduleState in
// schedules.go), and the same for sensors (see buildSensorState in
// sensors.go).
func CollectDefinitionsRoster(ctx context.Context, c *DagsterCollector) error {
	req := getDefinitionsRosterRequest()

	resp, err := getDefinitionsRoster(ctx, req, c.client)
	if err != nil {
		log.Printf("failed to collect definitions roster from dagster: %v", err)
		return err
	}

	knownJobs := buildKnownJobs(resp)
	scheduleStatus, scheduleTickStatus := buildScheduleState(resp)
	scheduleDue := buildScheduleDue(resp, float64(time.Now().Unix()))
	sensorStatus, sensorTickStatus := buildSensorState(resp)
	jobTags := buildJobTags(resp, c.jobTagKeys)
	jobAutomation := buildJobAutomation(resp)
	jobRepositories := buildJobRepositories(resp)

	c.mutex.Lock()
	defer c.mutex.Unlock()

	c.knownJobs = knownJobs
	c.jobRepositories = jobRepositories
	c.scheduleStatus = scheduleStatus
	c.scheduleTickStatus = scheduleTickStatus
	c.scheduleDue = scheduleDue
	c.sensorStatus = sensorStatus
	c.sensorTickStatus = sensorTickStatus

	retained := retainedJobs(c, knownJobs)

	keepRetained(jobTags, c.jobTags, retained)
	c.jobTags = jobTags
	keepRetained(jobAutomation, c.jobAutomation, retained)
	c.jobAutomation = jobAutomation

	pruneCompletedRunsCounter(c, retained)
	if !c.completedRunsDisabled {
		seedCompletedRunsCounter(c, knownJobs)
	}
	pruneLastRunStatus(c, retained)

	return nil
}

// keepRetained copies into next the previous value of every job that is
// missing from this roster but still retained. Not replaced wholesale like the
// schedule maps: an alert joined on a per-job series would go silent for
// exactly the broken code location retainedJobs guards against.
func keepRetained[V any](next, previous map[JobKey]V, retained map[JobKey]struct{}) {
	for key, value := range previous {
		if _, inRoster := next[key]; inRoster {
			continue
		}
		if _, ok := retained[key]; ok {
			next[key] = value
		}
	}
}

// jobAbsenceGraceScrapes is how many consecutive definitions-roster
// responses a job has to be missing from before its series are pruned.
const jobAbsenceGraceScrapes = 3

// retainedJobs returns the set of jobs whose series the pruners should keep:
// everything in the current roster, plus jobs that are absent from it but
// whose absence isn't (yet) evidence that the job is gone.
//
// repositoriesOrError omits a code location that fails to load instead of
// erroring out, so "deleted from Dagster" and "its code location is broken
// right now" look identical in the roster. Pruning on the first absence
// therefore resets dagster_completed_runs_total to 0 and drops
// dagster_last_run_info for every job in a location that a bad deploy broke
// — a counter reset that makes increase() over the outage overcount, and
// silenced last-run alerts for exactly the jobs that just broke.
//
// Two things hold a job back. A location that CollectCodeLocationStatus
// currently reports as failing to load (workspaceOrError still lists it,
// unlike repositoriesOrError) explains the absence outright, so its jobs are
// retained indefinitely. Everything else is retained until it has been missing
// from jobAbsenceGraceScrapes consecutive rosters, which covers a location
// that's broken but whose load error hasn't landed in c.codeLocationLoadError
// yet — the two collectors run concurrently, so that map can be one cycle
// behind the roster.
//
// Callers must hold c.mutex.
func retainedJobs(c *DagsterCollector, known map[JobKey]struct{}) map[JobKey]struct{} {
	// retained: jobs whose series must survive this roster. The caller
	// prunes every job not in it.
	retained := make(map[JobKey]struct{}, len(known))
	for key := range known {
		retained[key] = struct{}{}
	}

	absence := make(map[JobKey]int)
	consider := func(key JobKey) {
		if _, ok := known[key]; ok {
			return
		}
		if _, ok := absence[key]; ok {
			return
		}
		if c.codeLocationLoadError[key.LocationName] {
			absence[key] = c.jobAbsenceStreak[key]
			retained[key] = struct{}{}
			return
		}
		streak := c.jobAbsenceStreak[key] + 1
		// Gone for jobAbsenceGraceScrapes rosters in a row: treat as deleted.
		if streak >= jobAbsenceGraceScrapes {
			return
		}
		absence[key] = streak
		retained[key] = struct{}{}
	}

	for key := range c.trackedCompletedRunKeys {
		consider(key)
	}
	for key := range c.lastRunStatus {
		consider(key)
	}

	c.jobAbsenceStreak = absence

	return retained
}
