package collector

import _ "embed"

// GraphQLAutoMaterializePausedResponse is the shape of
// instance.autoMaterializePaused, a non-null Boolean.
type GraphQLAutoMaterializePausedResponse struct {
	Data struct {
		Instance struct {
			AutoMaterializePaused bool `json:"autoMaterializePaused"`
		} `json:"instance"`
	} `json:"data"`
	graphQLErrors
}

//go:embed queries/get_auto_materialize_paused.graphql
var autoMaterializePausedQuery string

func getAutoMaterializePausedRequest() *GraphQLRequest {
	return &GraphQLRequest{
		Query: autoMaterializePausedQuery,
	}
}
