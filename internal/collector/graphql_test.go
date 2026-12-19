package collector

import (
	"bytes"
	"context"
	"crypto/x509"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"net/http/httptest"
	"os"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestGetRunsRequest(t *testing.T) {
	tests := []struct {
		statuses             []string
		updatedAfter         float64
		cursor               string
		limit                int
		expectedUpdatedAfter float64
	}{
		{
			statuses:             []string{"SUCCESS", "FAILED"},
			updatedAfter:         1000000,
			cursor:               "run_abc",
			limit:                500,
			expectedUpdatedAfter: 1000000,
		},
	}

	for _, tc := range tests {
		req := getRunsRequest(tc.statuses, tc.updatedAfter, tc.cursor, tc.limit)
		assert.Equal(t, req.Variables["statuses"], tc.statuses)
		assert.Equal(t, req.Variables["updatedAfter"], tc.expectedUpdatedAfter)
		assert.Equal(t, req.Variables["cursor"], tc.cursor)
		assert.Equal(t, req.Variables["limit"], tc.limit)
		assert.Contains(t, req.Query, "query")
	}
}

func TestGetRunsRequestWithNilUpdatedAfterAndCursor(t *testing.T) {
	tests := []struct {
		statuses     []string
		updatedAfter float64
	}{
		{
			statuses:     []string{"QUEUED"},
			updatedAfter: 0.0,
		},
	}

	for _, tc := range tests {
		req := getRunsRequest(tc.statuses, tc.updatedAfter, "", 500)
		assert.Equal(t, req.Variables["statuses"], tc.statuses)
		assert.Nil(t, req.Variables["updatedAfter"])
		assert.Nil(t, req.Variables["cursor"])
		assert.Contains(t, req.Query, "query")
	}
}

func TestGetRuns(t *testing.T) {
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			t.Errorf("expected POST request, got %s", r.Method)
		}
		if r.Header.Get("Content-Type") != "application/json" {
			t.Errorf("expected Content-Type application/json, got %s", r.Header.Get("Content-Type"))
		}
		mockResp := GraphQLRunsResponse{}
		mockResp.Data.RunsOrError.Typename = "Runs"
		mockResp.Data.RunsOrError.Results = []Run{
			{
				RunId:        "run_123",
				JobName:      "test_job",
				Status:       "STARTED",
				CreationTime: 1710000000.0,
				UpdateTime:   1720000000.0,
				EndTime:      1730000000.0,
				RepositoryOrigin: &RunRepositoryOrigin{
					RepositoryName:         "__repository__",
					RepositoryLocationName: "test_location",
				},
			},
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		err := json.NewEncoder(w).Encode(mockResp)
		if err != nil {
			t.Fatalf("failed to encode response: %v", err)
		}
	}))
	defer ts.Close()

	req := getRunsRequest([]string{"STARTED"}, 0.0, "", 500)

	resp, err := getRuns(t.Context(), req, dagsterClient{endpoint: ts.URL})

	require.NoError(t, err)
	require.NotNil(t, resp)

	require.Len(t, resp.Data.RunsOrError.Results, 1)

	result := resp.Data.RunsOrError.Results[0]
	assert.Equal(t, "run_123", result.RunId)
	assert.Equal(t, "STARTED", result.Status)
	require.NotNil(t, result.RepositoryOrigin)
	assert.Equal(t, "test_location", result.RepositoryOrigin.RepositoryLocationName)
}

func TestGetRunsRespectsContextTimeout(t *testing.T) {
	unblock := make(chan struct{})

	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// Simulate a Dagster instance that never responds in time. There is
		// no http.Client-level Timeout anymore (see graphql.go) — ctx must
		// be the only thing that can end this request.
		<-unblock
	}))
	// unblock must be closed before ts.Close(), since Close() waits for the
	// in-flight handler above to return.
	defer ts.Close()
	defer close(unblock)

	ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer cancel()

	req := getRunsRequest(nil, 0.0, "", 500)

	start := time.Now()
	_, err := getRuns(ctx, req, dagsterClient{endpoint: ts.URL})
	elapsed := time.Since(start)

	require.Error(t, err)
	assert.Less(t, elapsed, 2*time.Second, "request should have been cancelled by the context deadline, not left to hang")
}

func TestGetRunsWithServerError(t *testing.T) {
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer ts.Close()

	req := getRunsRequest(nil, 0.0, "", 500)
	response, err := getRuns(t.Context(), req, dagsterClient{endpoint: ts.URL})

	assert.Error(t, err)
	assert.Nil(t, response)
}

func TestDoGraphQLDoesNotForwardTokenOnRedirect(t *testing.T) {
	for _, code := range []int{http.StatusFound, http.StatusTemporaryRedirect} {
		t.Run(http.StatusText(code), func(t *testing.T) {
			var hits atomic.Int32
			target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				hits.Add(1)
			}))
			defer target.Close()

			origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				http.Redirect(w, r, target.URL+"/graphql", code)
			}))
			defer origin.Close()

			_, err := GetVersion(t.Context(), GetVersionRequest(), origin.URL, "agent:acme:secret")

			require.Error(t, err)
			assert.ErrorContains(t, err, strconv.Itoa(code))
			assert.ErrorContains(t, err, target.URL+"/graphql", "the error should say where the redirect pointed")
			assert.Zero(t, hits.Load(), "the redirect target must never be contacted")
		})
	}
}

// The Dagster+ auth header is the whole point of the token: it must be sent
// verbatim when configured, and must be entirely absent (not empty-valued)
// when it isn't, so the OSS request stays byte-for-byte what it always was.
func TestDoGraphQLSetsAuthHeaderOnlyWhenTokenIsSet(t *testing.T) {
	tests := []struct {
		name       string
		token      string
		wantHeader string
		wantSet    bool
	}{
		{name: "token configured (Dagster+)", token: "agent:acme:secret", wantHeader: "agent:acme:secret", wantSet: true},
		{name: "no token (OSS)", token: "", wantSet: false},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			var gotHeader string
			var headerPresent bool

			ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				gotHeader = r.Header.Get(dagsterCloudAPITokenHeader)
				_, headerPresent = r.Header[dagsterCloudAPITokenHeader]
				// Content-Type must always be sent regardless of auth.
				assert.Equal(t, "application/json", r.Header.Get("Content-Type"))
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusOK)
				_, err := w.Write([]byte(`{"data": {"version": "1.13.15"}}`))
				assert.NoError(t, err)
			}))
			defer ts.Close()

			_, err := GetVersion(t.Context(), GetVersionRequest(), ts.URL, tc.token)
			require.NoError(t, err)

			assert.Equal(t, tc.wantSet, headerPresent,
				"the auth header should be present exactly when a token is configured")
			assert.Equal(t, tc.wantHeader, gotHeader)
		})
	}
}

// makeRunsPage builds n runs named run_<offset>..run_<offset+n-1>, for use
// as a canned page of results in the fake server below.
func makeRunsPage(offset, n int) []Run {
	runs := make([]Run, n)
	for i := range n {
		runs[i] = Run{RunId: fmt.Sprintf("run_%d", offset+i), JobName: "job_a", Status: "SUCCESS"}
	}
	return runs
}

func TestFetchRunPagesPaginatesUntilAShortPage(t *testing.T) {
	const pageSize = 3
	pages := [][]Run{
		makeRunsPage(0, pageSize), // full page: expect another request
		makeRunsPage(3, pageSize), // full page: expect another request
		makeRunsPage(6, 1),        // short page: this must be the last request
	}

	var seenCursors []string
	call := 0

	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req GraphQLRequest
		require.NoError(t, json.NewDecoder(r.Body).Decode(&req))
		if cursor, ok := req.Variables["cursor"]; ok && cursor != nil {
			seenCursors = append(seenCursors, cursor.(string))
		} else {
			seenCursors = append(seenCursors, "")
		}

		require.Less(t, call, len(pages), "fetchRunPages made more requests than expected")
		mockResp := GraphQLRunsResponse{}
		mockResp.Data.RunsOrError.Typename = "Runs"
		mockResp.Data.RunsOrError.Results = pages[call]
		call++

		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		require.NoError(t, json.NewEncoder(w).Encode(mockResp))
	}))
	defer ts.Close()

	var got []Run
	err := fetchRunPages(t.Context(), []string{"SUCCESS"}, 0, dagsterClient{endpoint: ts.URL}, pageSize, func(page []Run) error {
		got = append(got, page...)
		return nil
	})

	require.NoError(t, err)
	assert.Equal(t, 3, call, "expected exactly 3 page requests (2 full pages + 1 short page)")
	assert.Len(t, got, 7)
	assert.Equal(t, []string{"", "run_2", "run_5"}, seenCursors,
		"each page's cursor should be the runId of the previous page's last result")
}

// A pageSize of zero or less makes "len(results) < pageSize" false for an
// empty page, which used to fall through to results[len(results)-1] and
// panic with index out of range [-1] — inside one of scrapeDagster's
// goroutines, so it took the whole process down rather than failing a
// scrape. config.Load rejects such a pageSize now, but fetchRunPages
// shouldn't depend on its caller to stay memory-safe.
func TestFetchRunPagesStopsOnAnEmptyPageWhateverThePageSize(t *testing.T) {
	for _, pageSize := range []int{0, -1} {
		t.Run(fmt.Sprintf("pageSize=%d", pageSize), func(t *testing.T) {
			calls := 0
			ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				calls++
				require.Less(t, calls, 5, "fetchRunPages should have stopped after the first empty page")
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusOK)
				_, err := w.Write([]byte(`{"data": {"runsOrError": {"__typename": "Runs", "results": []}}}`))
				assert.NoError(t, err)
			}))
			defer ts.Close()

			pages := 0
			require.NotPanics(t, func() {
				err := fetchRunPages(t.Context(), []string{"SUCCESS"}, 0, dagsterClient{endpoint: ts.URL}, pageSize, func(page []Run) error {
					pages++
					return nil
				})
				assert.NoError(t, err)
			})

			assert.Equal(t, 1, calls, "an empty first page should end pagination immediately")
			assert.Equal(t, 1, pages)
		})
	}
}

// The top-level "errors" array is carried by the embedded graphQLErrors
// struct, so it reaches Go through promoted fields rather than a field
// declared on each response type. Embedding is supposed to leave the wire
// format untouched — this checks that it actually does, for each response
// type, since nothing else in the suite exercises this channel.
func TestGraphQLTopLevelErrorsAreReported(t *testing.T) {
	const body = `{"data": {}, "errors": [{"message": "Cannot query field \"nope\""}]}`

	queries := map[string]func(ctx context.Context, endpoint string) error{
		"runsOrError": func(ctx context.Context, endpoint string) error {
			_, err := getRuns(ctx, getRunsRequest([]string{"SUCCESS"}, 0, "", 500), dagsterClient{endpoint: endpoint})
			return err
		},
		"repositoriesOrError": func(ctx context.Context, endpoint string) error {
			_, err := getDefinitionsRoster(ctx, getDefinitionsRosterRequest(), dagsterClient{endpoint: endpoint})
			return err
		},
		"workspaceOrError": func(ctx context.Context, endpoint string) error {
			_, err := getWorkspaceStatus(ctx, getWorkspaceStatusRequest(), dagsterClient{endpoint: endpoint})
			return err
		},
		"version": func(ctx context.Context, endpoint string) error {
			_, err := GetVersion(ctx, GetVersionRequest(), endpoint, "")
			return err
		},
	}

	for name, query := range queries {
		t.Run(name, func(t *testing.T) {
			ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusOK)
				_, err := w.Write([]byte(body))
				assert.NoError(t, err)
			}))
			defer ts.Close()

			err := query(t.Context(), ts.URL)

			require.Error(t, err)
			assert.Contains(t, err.Error(), "Cannot query field",
				"the GraphQL error message should survive decoding through the embedded struct")
		})
	}
}

func TestGraphQLReportsEveryTopLevelError(t *testing.T) {
	const body = `{"data": {}, "errors": [{"message": "first problem"}, {"message": "second problem"}]}`
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, err := w.Write([]byte(body))
		assert.NoError(t, err)
	}))
	defer ts.Close()

	_, err := getDefinitionsRoster(t.Context(), getDefinitionsRosterRequest(), dagsterClient{endpoint: ts.URL})

	require.Error(t, err)
	assert.Contains(t, err.Error(), "first problem")
	assert.Contains(t, err.Error(), "second problem",
		"a response with several errors should not look like it had only one")
}

func TestDoGraphQLRejectsAResponseBodyOverTheLimit(t *testing.T) {
	original := maxResponseBytes
	maxResponseBytes = 1 << 10
	t.Cleanup(func() { maxResponseBytes = original })

	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		// A valid-looking document that never ends, as a misconfigured
		// endpoint that streams would produce.
		_, _ = w.Write([]byte(`{"data": {"padding": "`))
		chunk := bytes.Repeat([]byte("x"), 1<<10)
		for range 64 {
			if _, err := w.Write(chunk); err != nil {
				return
			}
		}
	}))
	defer ts.Close()

	_, err := getDefinitionsRoster(t.Context(), getDefinitionsRosterRequest(), dagsterClient{endpoint: ts.URL})

	require.Error(t, err)
	assert.Contains(t, err.Error(), "exceeds",
		"the failure should say the body was too large, not just that decoding failed")
}

func TestDoGraphQLTrustsOnlyTheConfiguredCA(t *testing.T) {
	ts := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, err := w.Write([]byte(`{"data": {"repositoriesOrError": {"__typename": "RepositoryConnection", "nodes": []}}}`))
		assert.NoError(t, err)
	}))
	defer ts.Close()
	client := dagsterClient{endpoint: ts.URL}

	_, err := getDefinitionsRoster(t.Context(), getDefinitionsRosterRequest(), client)
	require.Error(t, err, "a server whose certificate no trusted CA signed should be refused")
	assert.Contains(t, err.Error(), "certificate")

	pool := x509.NewCertPool()
	pool.AddCert(ts.Certificate())
	SetRootCAs(pool)
	t.Cleanup(func() { SetRootCAs(nil) })

	_, err = getDefinitionsRoster(t.Context(), getDefinitionsRosterRequest(), client)
	assert.NoError(t, err, "the same server should be accepted once its CA is configured")
}

func captureLog(t *testing.T) *bytes.Buffer {
	t.Helper()
	var buf bytes.Buffer
	log.SetOutput(&buf)
	t.Cleanup(func() { log.SetOutput(os.Stderr) })
	return &buf
}

func TestGraphQLOperationName(t *testing.T) {
	assert.Equal(t, "GetAssetNodes", graphQLOperationName(getAssetNodesRequest(true)))
	assert.Equal(t, "GetAssetsLatestInfo", graphQLOperationName(getAssetsLatestInfoRequest(nil)))
	assert.Equal(t, "unknown", graphQLOperationName(&GraphQLRequest{Query: "{ version }"}))
}

func TestDoGraphQLLogsTimingOnlyWhenDebugIsOn(t *testing.T) {
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`{"data": {"assetsLatestInfo": []}}`))
	}))
	defer ts.Close()

	req := getAssetsLatestInfoRequest([]AssetKeyPath{{"secret_schema", "secret_table"}, {"b"}})

	buf := captureLog(t)
	_, err := query[GraphQLAssetsLatestInfoResponse](t.Context(), req, dagsterClient{endpoint: ts.URL})
	require.NoError(t, err)
	assert.Empty(t, buf.String(), "no timing log unless debug is enabled")

	_, err = query[GraphQLAssetsLatestInfoResponse](t.Context(), req, dagsterClient{endpoint: ts.URL, debug: true})
	require.NoError(t, err)
	out := buf.String()
	assert.Contains(t, out, "GetAssetsLatestInfo")
	assert.Contains(t, out, "2 asset keys")
	assert.Contains(t, out, "response 34 bytes")
	assert.NotContains(t, out, "secret", "asset names must stay out of the log")
}

func TestDoGraphQLLogsDurationOfFailedCalls(t *testing.T) {
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusBadGateway)
	}))
	defer ts.Close()

	buf := captureLog(t)
	_, err := query[GraphQLAssetNodesResponse](t.Context(), getAssetNodesRequest(true), dagsterClient{endpoint: ts.URL, debug: true})
	require.Error(t, err)
	assert.Contains(t, buf.String(), "GetAssetNodes")
	assert.Contains(t, buf.String(), "failed:")
}

// graphQLRequestCount is how many requests of one operation the histogram has
// seen so far. The histogram is package-level, so a test compares before and
// after rather than expecting zero.
func graphQLRequestCount(t *testing.T, operation string) uint64 {
	t.Helper()
	var m dto.Metric
	require.NoError(t, graphQLRequestDuration.WithLabelValues(operation).(prometheus.Metric).Write(&m))
	return m.GetHistogram().GetSampleCount()
}

func TestDoGraphQLRecordsDurationPerOperation(t *testing.T) {
	status := http.StatusOK
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(status)
		_, _ = w.Write([]byte(`{"data": {"assetNodes": []}}`))
	}))
	defer ts.Close()

	client := dagsterClient{endpoint: ts.URL}
	req := getAssetNodesRequest(true)
	before := graphQLRequestCount(t, "GetAssetNodes")
	other := graphQLRequestCount(t, "GetAssetKeys")

	_, err := query[GraphQLAssetNodesResponse](t.Context(), req, client)
	require.NoError(t, err)
	assert.Equal(t, before+1, graphQLRequestCount(t, "GetAssetNodes"))

	status = http.StatusBadGateway
	_, err = query[GraphQLAssetNodesResponse](t.Context(), req, client)
	require.Error(t, err)
	assert.Equal(t, before+2, graphQLRequestCount(t, "GetAssetNodes"), "a failed request is recorded too")

	assert.Equal(t, other, graphQLRequestCount(t, "GetAssetKeys"), "another operation is not touched")
}

// graphQLRequestErrorCount is how many requests of one operation have failed so
// far. Like the histogram it is package-level, so a test compares before and
// after.
func graphQLRequestErrorCount(t *testing.T, operation string) float64 {
	t.Helper()
	var m dto.Metric
	require.NoError(t, graphQLRequestErrors.WithLabelValues(operation).Write(&m))
	return m.GetCounter().GetValue()
}

func TestDoGraphQLCountsFailedRequestsPerOperation(t *testing.T) {
	reply := func(w http.ResponseWriter) { _, _ = w.Write([]byte(`{"data": {"assetNodes": []}}`)) }
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { reply(w) }))
	defer ts.Close()

	client := dagsterClient{endpoint: ts.URL}
	req := getAssetNodesRequest(true)
	before := graphQLRequestErrorCount(t, "GetAssetNodes")
	other := graphQLRequestErrorCount(t, "GetAssetKeys")

	_, err := query[GraphQLAssetNodesResponse](t.Context(), req, client)
	require.NoError(t, err)
	assert.Equal(t, before, graphQLRequestErrorCount(t, "GetAssetNodes"), "a request that succeeded is not an error")

	ts.Config.Handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(http.StatusBadGateway) })
	_, err = query[GraphQLAssetNodesResponse](t.Context(), req, client)
	require.Error(t, err)
	assert.Equal(t, before+1, graphQLRequestErrorCount(t, "GetAssetNodes"), "a bad status is an error")

	ts.Config.Handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`{"errors": [{"message": "Cannot query field 'nope' on type 'AssetNode'."}]}`))
	})
	_, err = query[GraphQLAssetNodesResponse](t.Context(), req, client)
	require.Error(t, err)
	assert.Equal(t, before+2, graphQLRequestErrorCount(t, "GetAssetNodes"), "a GraphQL error in a 200 reply is an error")

	assert.Equal(t, other, graphQLRequestErrorCount(t, "GetAssetKeys"), "another operation is not touched")
}

func TestCollectorExposesGraphQLRequestErrorsAtZeroBeforeAnyFailure(t *testing.T) {
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`{"data": {"assetNodes": []}}`))
	}))
	defer ts.Close()
	_, err := query[GraphQLAssetNodesResponse](t.Context(), getAssetNodesRequest(true), dagsterClient{endpoint: ts.URL})
	require.NoError(t, err)

	c := NewDagsterCollector(t.Context(), testOptions(ts.URL))
	reg := prometheus.NewPedanticRegistry()
	require.NoError(t, reg.Register(c))
	families, err := reg.Gather()
	require.NoError(t, err)

	for _, f := range families {
		if f.GetName() != "dagster_exporter_graphql_request_errors_total" {
			continue
		}
		for _, m := range f.GetMetric() {
			require.Len(t, m.GetLabel(), 1, "operation is the only label")
			assert.Equal(t, "operation", m.GetLabel()[0].GetName())
			if m.GetLabel()[0].GetValue() == "GetAssetNodes" {
				return
			}
		}
		t.Fatal("GetAssetNodes was requested, so its series should exist")
	}
	t.Fatal("dagster_exporter_graphql_request_errors_total is not exposed")
}

func TestCollectorExposesGraphQLRequestDuration(t *testing.T) {
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`{"data": {"assetNodes": []}}`))
	}))
	defer ts.Close()
	_, err := query[GraphQLAssetNodesResponse](t.Context(), getAssetNodesRequest(true), dagsterClient{endpoint: ts.URL})
	require.NoError(t, err)

	c := NewDagsterCollector(t.Context(), testOptions(ts.URL))
	reg := prometheus.NewPedanticRegistry()
	require.NoError(t, reg.Register(c))
	families, err := reg.Gather()
	require.NoError(t, err)

	for _, f := range families {
		if f.GetName() != "dagster_exporter_graphql_request_duration_seconds" {
			continue
		}
		for _, m := range f.GetMetric() {
			require.Len(t, m.GetLabel(), 1, "operation is the only label")
			assert.Equal(t, "operation", m.GetLabel()[0].GetName())
		}
		return
	}
	t.Fatal("dagster_exporter_graphql_request_duration_seconds is not exposed")
}
