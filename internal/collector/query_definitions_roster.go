package collector

import (
	"context"
	_ "embed"
)

// GraphQLDefinitionsRosterResponse is the shape of repositoriesOrError used
// to build the exporter's view of "what exists": known jobs (JobKey,
// pruning/seeding for completed-run counters and last-run status) and known
// schedules/sensors with their most recent tick, in one fetch. Dagster's
// Repository type exposes jobs, schedules, and sensors as independent
// sibling fields (not reachable only via jobs), so all three can be
// requested together without any per-job/per-schedule/per-sensor
// follow-up query. Schedule.scheduleState and Sensor.sensorState are both
// InstigationState under the hood, hence the identical status/ticks shape.
type GraphQLDefinitionsRosterResponse struct {
	Data struct {
		RepositoriesOrError struct {
			Typename string `json:"__typename"`
			Nodes    []struct {
				Name     string `json:"name"`
				Location struct {
					Name string `json:"name"`
				} `json:"location"`
				Jobs []struct {
					Name string `json:"name"`
					Tags []struct {
						Key   string `json:"key"`
						Value string `json:"value"`
					} `json:"tags"`
				} `json:"jobs"`
				Schedules []struct {
					Name         string `json:"name"`
					CronSchedule string `json:"cronSchedule"`
					PipelineName string `json:"pipelineName"`
					// PotentialTickTimestamps are cron times around now.
					PotentialTickTimestamps []float64 `json:"potentialTickTimestamps"`
					ScheduleState           struct {
						Status           string `json:"status"`
						TypeSpecificData *struct {
							StartTimestamp *float64 `json:"startTimestamp"`
						} `json:"typeSpecificData"`
						Ticks []struct {
							Status    string  `json:"status"`
							Timestamp float64 `json:"timestamp"`
						} `json:"ticks"`
					} `json:"scheduleState"`
				} `json:"schedules"`
				Sensors []struct {
					Name    string `json:"name"`
					Targets []struct {
						PipelineName string `json:"pipelineName"`
					} `json:"targets"`
					SensorState struct {
						Status string `json:"status"`
						Ticks  []struct {
							Status    string  `json:"status"`
							Timestamp float64 `json:"timestamp"`
						} `json:"ticks"`
					} `json:"sensorState"`
				} `json:"sensors"`
			} `json:"nodes"`
			Message string   `json:"message"`
			Stack   []string `json:"stack"`
		} `json:"repositoriesOrError"`
	} `json:"data"`
	graphQLErrors
}

//go:embed queries/get_definitions_roster.graphql
var definitionsRosterQuery string

func getDefinitionsRosterRequest() *GraphQLRequest {
	return &GraphQLRequest{
		Query: definitionsRosterQuery,
	}
}

func getDefinitionsRoster(ctx context.Context, request *GraphQLRequest, client dagsterClient) (*GraphQLDefinitionsRosterResponse, error) {
	var resp GraphQLDefinitionsRosterResponse
	if err := doGraphQL(ctx, request, client, &resp); err != nil {
		return nil, err
	}

	if repositoriesOrError := resp.Data.RepositoriesOrError; repositoriesOrError.Typename != "RepositoryConnection" {
		return nil, unexpectedUnionMember("repositoriesOrError", "RepositoryConnection", repositoriesOrError.Typename, repositoriesOrError.Message, repositoriesOrError.Stack)
	}

	return &resp, nil
}
