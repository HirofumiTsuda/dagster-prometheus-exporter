package collector

import (
	"context"
	_ "embed"
	"fmt"
)

//go:embed queries/get_version.graphql
var versionQuery string

type GraphQLVersionResponse struct {
	Data struct {
		Version string `json:"version"`
	} `json:"data"`
	graphQLErrors
}

func GetVersionRequest() *GraphQLRequest {

	return &GraphQLRequest{
		Query:     versionQuery,
		Variables: nil,
	}
}

// GetVersion is the exported entry the readiness handler uses. It takes the
// endpoint and (optional) Dagster+ token as plain strings rather than the
// unexported dagsterClient, so package server can call it without reaching
// into this package's internals; the client is assembled here.
func GetVersion(ctx context.Context, request *GraphQLRequest, dagsterGraphQLEndpoint, dagsterCloudAPIToken string) (*GraphQLVersionResponse, error) {
	client := dagsterClient{endpoint: dagsterGraphQLEndpoint, token: dagsterCloudAPIToken}
	var resp GraphQLVersionResponse
	if err := doGraphQL(ctx, request, client, &resp); err != nil {
		return nil, err
	}

	// version isn't a union, so there's no __typename to check. An empty
	// value is the only signal that the reply didn't carry what /readyz
	// needs.
	if len(resp.Data.Version) == 0 {
		return nil, fmt.Errorf("graphql version response missing version")
	}

	return &resp, nil
}
