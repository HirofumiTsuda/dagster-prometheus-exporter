package collector

import (
	"context"
	_ "embed"
)

// RunRepositoryOrigin identifies the code location a Run was launched from,
// as recorded on the run itself (a launch-time snapshot, not a live lookup).
type RunRepositoryOrigin struct {
	RepositoryName         string `json:"repositoryName"`
	RepositoryLocationName string `json:"repositoryLocationName"`
}

// RunTag is one Dagster run tag (key/value pair). Notably includes
// "dagster/concurrency_key" for runs subject to a tag-based run-queue
// concurrency limit (dagster.yaml's concurrency.runs.tag_concurrency_limits)
// — see CollectConcurrencyKeyBacklog.
type RunTag struct {
	Key   string `json:"key"`
	Value string `json:"value"`
}

// unknownLocationName is the location label for runs whose repositoryOrigin
// is absent (launched outside a code location, or old enough to predate the
// field). The surrounding underscores keep it from colliding with a real
// code location name: a collision would sum "we don't know where this ran"
// and "it ran in the location called unknown" into one series, and would
// also defeat the pruning in pruneLastRunStatus/pruneCompletedRunsCounter,
// which relies on placeholder keys never matching a live location.
const unknownLocationName = "__unknown__"

// location returns the code location a run was launched from, falling back
// to unknownLocationName when repositoryOrigin is absent.
func (r Run) location() string {
	if r.RepositoryOrigin == nil {
		return unknownLocationName
	}
	return r.RepositoryOrigin.RepositoryLocationName
}

type Run struct {
	RunId            string               `json:"runId"`
	JobName          string               `json:"jobName"`
	Status           string               `json:"status"`
	CreationTime     float64              `json:"creationTime"`
	StartTime        float64              `json:"startTime"`
	UpdateTime       float64              `json:"updateTime"`
	EndTime          float64              `json:"endTime"`
	Tags             []RunTag             `json:"tags"`
	RepositoryOrigin *RunRepositoryOrigin `json:"repositoryOrigin"`
}

type GraphQLRunsResponse struct {
	Data struct {
		RunsOrError struct {
			Typename string   `json:"__typename"`
			Results  []Run    `json:"results"`
			Message  string   `json:"message"`
			Stack    []string `json:"stack"`
		} `json:"runsOrError"`
	} `json:"data"`
	graphQLErrors
}

//go:embed queries/get_runs.graphql
var runsQuery string

func getRunsRequest(statuses []string, updateAfter float64, cursor string, limit int) *GraphQLRequest {

	var updatedAfter interface{} = updateAfter
	if updateAfter == 0.0 {
		updatedAfter = nil
	}
	var cursorVar interface{} = cursor
	if cursor == "" {
		cursorVar = nil
	}
	variables := map[string]interface{}{
		"statuses":     statuses,
		"updatedAfter": updatedAfter,
		"cursor":       cursorVar,
		"limit":        limit,
	}
	return &GraphQLRequest{
		Query:     runsQuery,
		Variables: variables,
	}
}

// fetchRunPages fetches every run matching statuses/updateAfter, paging
// through runsOrError via cursor and invoking onPage once per page, instead
// of accumulating every run into memory before returning. The caller is
// expected to fold each page into its own (much smaller) aggregate state.
//
// The cursor Dagster expects is simply the runId of the last run already
// seen (not an opaque token) — see
// https://github.com/dagster-io/dagster/issues/31024#issuecomment-5126177124.
func fetchRunPages(ctx context.Context, statuses []string, updateAfter float64, client dagsterClient, pageSize int, onPage func([]Run) error) error {
	cursor := ""

	for {
		req := getRunsRequest(statuses, updateAfter, cursor, pageSize)
		resp, err := getRuns(ctx, req, client)
		if err != nil {
			return err
		}

		results := resp.Data.RunsOrError.Results
		if err := onPage(results); err != nil {
			return err
		}

		// An empty page always ends pagination, checked separately from the
		// short-page test below rather than folded into it: with a pageSize
		// of zero or less, "len(results) < pageSize" is false for an empty
		// page, and the cursor line would then index results[-1] and panic.
		// config.Load rejects such a pageSize, but this loop shouldn't
		// depend on its caller to stay memory-safe.
		if len(results) == 0 || len(results) < pageSize {
			return nil
		}
		cursor = results[len(results)-1].RunId
	}
}

func getRuns(ctx context.Context, request *GraphQLRequest, client dagsterClient) (*GraphQLRunsResponse, error) {
	var resp GraphQLRunsResponse
	if err := doGraphQL(ctx, request, client, &resp); err != nil {
		return nil, err
	}

	if runsOrError := resp.Data.RunsOrError; runsOrError.Typename != "Runs" {
		return nil, unexpectedUnionMember("runsOrError", "Runs", runsOrError.Typename, runsOrError.Message, runsOrError.Stack)
	}

	return &resp, nil
}
