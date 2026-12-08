package collector

import (
	"context"
	_ "embed"
)

type GraphQLWorkspaceStatusResponse struct {
	Data struct {
		WorkspaceOrError struct {
			Typename        string `json:"__typename"`
			LocationEntries []struct {
				Name                string `json:"name"`
				LocationOrLoadError struct {
					Typename string   `json:"__typename"`
					Message  string   `json:"message"`
					Stack    []string `json:"stack"`
				} `json:"locationOrLoadError"`
			} `json:"locationEntries"`
			Message string   `json:"message"`
			Stack   []string `json:"stack"`
		} `json:"workspaceOrError"`
	} `json:"data"`
	graphQLErrors
}

//go:embed queries/get_workspace_status.graphql
var workspaceStatusQuery string

func getWorkspaceStatusRequest() *GraphQLRequest {
	return &GraphQLRequest{
		Query: workspaceStatusQuery,
	}
}

func getWorkspaceStatus(ctx context.Context, request *GraphQLRequest, client dagsterClient) (*GraphQLWorkspaceStatusResponse, error) {
	var resp GraphQLWorkspaceStatusResponse
	if err := doGraphQL(ctx, request, client, &resp); err != nil {
		return nil, err
	}

	if workspaceOrError := resp.Data.WorkspaceOrError; workspaceOrError.Typename != "Workspace" {
		return nil, unexpectedUnionMember("workspaceOrError", "Workspace", workspaceOrError.Typename, workspaceOrError.Message, workspaceOrError.Stack)
	}

	return &resp, nil
}
