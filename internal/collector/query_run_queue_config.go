package collector

import _ "embed"

// GraphQLRunQueueConfigResponse is the shape of instance.runQueueConfig.
// runQueueConfig is nullable: an instance without a queued run coordinator
// has none, and there is no run queue limit to export then.
type GraphQLRunQueueConfigResponse struct {
	Data struct {
		Instance struct {
			RunQueueConfig *struct {
				MaxConcurrentRuns int `json:"maxConcurrentRuns"`
			} `json:"runQueueConfig"`
		} `json:"instance"`
	} `json:"data"`
	graphQLErrors
}

//go:embed queries/get_run_queue_config.graphql
var runQueueConfigQuery string

func getRunQueueConfigRequest() *GraphQLRequest {
	return &GraphQLRequest{
		Query: runQueueConfigQuery,
	}
}
