package collector

import _ "embed"

// GraphQLAgentsResponse is the shape of the top-level agents field, which only
// Dagster+ has. Against open-source Dagster the query fails with a GraphQL
// error, so it must not be sent without a Dagster+ token.
//
// lastHeartbeatTime is nullable, hence the pointer.
type GraphQLAgentsResponse struct {
	Data struct {
		Agents []struct {
			Status            string   `json:"status"`
			LastHeartbeatTime *float64 `json:"lastHeartbeatTime"`
		} `json:"agents"`
	} `json:"data"`
	graphQLErrors
}

//go:embed queries/get_agents.graphql
var agentsQuery string

func getAgentsRequest() *GraphQLRequest {
	return &GraphQLRequest{
		Query: agentsQuery,
	}
}
