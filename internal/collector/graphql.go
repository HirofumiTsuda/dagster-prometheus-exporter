package collector

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"regexp"
	"strings"
	"time"

	"github.com/prometheus/client_golang/prometheus"
)

// closeBody closes an HTTP response body, discarding the error. By this
// point the response has already been read (or the caller is bailing out),
// so there's nothing actionable to do with a close failure — this just
// keeps that intentional discard out of every call site.
func closeBody(body io.Closer) {
	_ = body.Close()
}

// graphQLClient is shared by every query. A zero-value http.Client already
// reuses http.DefaultTransport's connection pool, so this isn't about
// pooling — it's about having one place to set client-level policy, and one
// seam to swap in tests.
//
// Timeout is intentionally left unset: callers control how long a request
// may run through the context they pass (see http.NewRequestWithContext in
// doGraphQL). Setting it here would silently cap the per-scrape deadline
// that DAGSTER_SCRAPING_TIMEOUT_SECONDS is supposed to own.
var graphQLClient = &http.Client{
	// Never follow redirects: the client would forward Dagster-Cloud-Api-Token,
	// and whatever SetHeaders added, to whatever host the redirect points at. A GraphQL endpoint has no reason
	// to redirect, so the 3xx is returned as-is and doGraphQL reports it as an
	// unexpected status code, along with where it pointed.
	//
	// Same-host redirects are refused too, including http:// -> https://.
	// Dagster+ answers an http:// endpoint with a 307 to https://, and
	// following it would hide that the first request already sent the token
	// in plain text. Failing makes that misconfiguration visible instead.
	CheckRedirect: func(*http.Request, []*http.Request) error {
		return http.ErrUseLastResponse
	},
}

// maxResponseBytes caps how much of a response doGraphQL will read. Without a
// cap, an endpoint that streams (a misconfigured URL, or the wrong server)
// makes the exporter allocate until the scrape deadline. The realistic worst
// case is a page of RUNS_PAGE_SIZE runs, or every asset key on a very large
// deployment, which is a few megabytes, so this is generous. A variable only
// so a test can lower it instead of streaming tens of megabytes.
var maxResponseBytes int64 = 64 << 20

// SetRootCAs makes the GraphQL client trust pool, for a Dagster endpoint
// served under a private CA (DAGSTER_GRAPHQL_CA_FILE). A nil pool puts the
// system roots back. The caller passes a pool that already holds the system
// roots, so a public CA keeps working.
//
// It replaces the client's transport, so call it before the first request,
// not while scrapes are running.
func SetRootCAs(pool *x509.CertPool) {
	transport, ok := http.DefaultTransport.(*http.Transport)
	if !ok {
		return
	}
	transport = transport.Clone()
	transport.TLSClientConfig = &tls.Config{RootCAs: pool, MinVersion: tls.VersionTLS12}
	graphQLClient.Transport = transport
}

// extraHeaders is set by SetHeaders.
var extraHeaders http.Header

// SetHeaders makes every GraphQL request carry headers, for a Dagster behind
// an authenticating proxy (DAGSTER_GRAPHQL_HEADERS). Unlike the Dagster+
// token, they turn nothing else on. Like SetRootCAs, call it before the first
// request.
func SetHeaders(headers http.Header) {
	extraHeaders = headers
}

// countingReader counts the bytes read through it, so the debug log can
// report a response's size without buffering the body.
type countingReader struct {
	r io.Reader
	n int64
}

func (c *countingReader) Read(p []byte) (int, error) {
	n, err := c.r.Read(p)
	c.n += int64(n)
	return n, err
}

var operationNamePattern = regexp.MustCompile(`(?m)^\s*(?:query|mutation)\s+(\w+)`)

// graphQLOperationName returns the operation name of a request's query, e.g.
// "GetAssetNodes", or "unknown" if the query is anonymous.
func graphQLOperationName(request *GraphQLRequest) string {
	if m := operationNamePattern.FindStringSubmatch(request.Query); m != nil {
		return m[1]
	}
	return "unknown"
}

// graphQLRequestDuration is how long each GraphQL operation takes, from the
// request being sent to the reply being decoded. It is package-level, like
// graphQLClient, because doGraphQL is a function and not a method, and the
// collector forwards it in Describe and Collect.
//
// The only label is the operation name, a fixed set of about fifteen: no asset
// names or variables, so nothing a user would not want to share. A request
// that failed is recorded too, since a timeout is the slowest request there is.
// The buckets run from a local SQLite Dagster, which answers in milliseconds,
// to a slow Dagster+ deployment, where one query can take tens of seconds.
var graphQLRequestDuration = prometheus.NewHistogramVec(
	prometheus.HistogramOpts{
		Name:    "dagster_exporter_graphql_request_duration_seconds",
		Help:    "Duration of each GraphQL request to Dagster, per operation",
		Buckets: []float64{0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30, 60},
	},
	[]string{"operation"},
)

// graphQLRequestErrors counts the requests that failed, per operation.
// scrape_errors_total counts failures per collector, and a collector that
// sends two requests, or keeps its result when one of them fails, cannot say
// which request it was (op_pool_concurrency does both).
//
// It is a counter of its own, not a result label on graphQLRequestDuration:
// that would double every operation's thirteen buckets for a number the
// histogram's _count already gives the total of.
//
// Each request creates its series, so it reads 0 from the operation's first
// request on. An absent series cannot be alerted on, and the e2e expects every
// family on /metrics even against a Dagster that fails nothing.
//
// A request counts as failed when doGraphQL returns an error. A failure that
// Dagster reports inside the reply, as a PythonError in a union, is read by
// the caller afterwards and is not counted here; the collector still fails.
var graphQLRequestErrors = prometheus.NewCounterVec(
	prometheus.CounterOpts{
		Name: "dagster_exporter_graphql_request_errors_total",
		Help: "Total number of GraphQL requests to Dagster that failed, per operation",
	},
	[]string{"operation"},
)

// logGraphQLTiming logs one GraphQL call's operation, duration, response size
// and, for the one query whose cost scales with its input, how many asset keys
// it asked for. It never logs the query text, variables or response, so a
// deployment's asset names stay out of logs users may share when reporting a
// slow scrape (issue #140).
func logGraphQLTiming(request *GraphQLRequest, elapsed time.Duration, counter *countingReader, err error) {
	var size int64
	if counter != nil {
		size = counter.n
	}
	line := fmt.Sprintf("debug: graphql %s took %v, response %d bytes", graphQLOperationName(request), elapsed.Round(time.Millisecond), size)
	if keys, ok := request.Variables["assetKeys"].([]assetKeyInput); ok {
		line += fmt.Sprintf(", %d asset keys", len(keys))
	}
	if err != nil {
		line += fmt.Sprintf(", failed: %v", err)
	}
	log.Print(line)
}

// graphQLErrors is embedded in every response type to carry GraphQL's
// top-level "errors" array. Embedding keeps the field promoted to the top
// level of the JSON document, so the wire format is unchanged.
//
// Note this is a different failure channel from the unions handled by
// unexpectedUnionMember: Dagster reports most query-level problems through
// the union, and only protocol-level problems (a malformed query, an
// unknown field) show up here.
type graphQLErrors struct {
	Errors []struct {
		Message string `json:"message"`
	} `json:"errors"`
}

func (e *graphQLErrors) err() error {
	if len(e.Errors) == 0 {
		return nil
	}
	// All of them: a query can fail in several places at once, and the first
	// message alone makes that look like a single problem.
	messages := make([]string, len(e.Errors))
	for i, graphQLError := range e.Errors {
		messages[i] = graphQLError.Message
	}
	return fmt.Errorf("graphql error: %s", strings.Join(messages, "; "))
}

// graphQLResponse is implemented by every response type, via the
// graphQLErrors it embeds. Callers pass a pointer to their own response
// value, so the pointer-receiver err() is in the method set.
type graphQLResponse interface {
	err() error
}

// dagsterClient bundles everything doGraphQL needs to reach one Dagster
// instance: its GraphQL endpoint and, for Dagster+, an API token. These two
// always travel together — a Dagster+ endpoint is useless without the token,
// and the token is meaningless without knowing which endpoint to send it to
// — so they're passed as one value through every query function rather than as
// two parallel parameters that could drift apart.
//
// The zero value (empty endpoint, empty token) is not usable; construct one
// with the endpoint set. A blank token means "no authentication", which is
// exactly right for OSS Dagster.
type dagsterClient struct {
	endpoint string
	token    string
	// debug makes doGraphQL log each call's duration and response size.
	debug bool
}

// dagsterCloudAPITokenHeader is the HTTP header Dagster+ authenticates
// requests with. OSS Dagster ignores it, so sending it there is harmless —
// but doGraphQL only sets it when a token is actually configured, to keep the
// OSS request byte-for-byte unchanged.
const dagsterCloudAPITokenHeader = "Dagster-Cloud-Api-Token"

// doGraphQL posts request to client.endpoint and decodes the reply into out,
// in the same shape as json.Unmarshal: the caller owns the destination value
// and passes a pointer to it.
//
// Every query goes through here so that transport-level policy — the
// context-controlled timeout, the status-code check, the top-level "errors"
// check, and the Dagster+ auth header — is defined once. It used to be copied
// into a separate 36-line function per query, and that duplication is exactly
// how the union checks in issue #69 came to exist in one copy but not the
// others.
func doGraphQL(ctx context.Context, request *GraphQLRequest, client dagsterClient, out graphQLResponse) (err error) {
	var body io.Reader
	var counter *countingReader
	start := time.Now()
	defer func() {
		elapsed := time.Since(start)
		operation := graphQLOperationName(request)
		graphQLRequestDuration.WithLabelValues(operation).Observe(elapsed.Seconds())
		failures := graphQLRequestErrors.WithLabelValues(operation)
		if err != nil {
			failures.Inc()
		}
		if client.debug {
			logGraphQLTiming(request, elapsed, counter, err)
		}
	}()

	jsonBytes, err := json.Marshal(request)
	if err != nil {
		return fmt.Errorf("failed to marshal graphql request: %w", err)
	}

	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, client.endpoint, bytes.NewBuffer(jsonBytes))
	if err != nil {
		return fmt.Errorf("failed to create http request: %w", err)
	}
	httpReq.Header.Set("Content-Type", "application/json")
	// Only sent when configured: an empty token means OSS Dagster, where the
	// header is unnecessary, and omitting it keeps the OSS request unchanged.
	if client.token != "" {
		httpReq.Header.Set(dagsterCloudAPITokenHeader, client.token)
	}
	for name, values := range extraHeaders {
		httpReq.Header[name] = values
	}

	resp, err := graphQLClient.Do(httpReq)
	if err != nil {
		return fmt.Errorf("failed to execute http request: %w", err)
	}
	defer closeBody(resp.Body)

	if resp.StatusCode != http.StatusOK {
		// graphQLClient doesn't follow redirects, so say where this one
		// pointed: the usual cause is an http:// endpoint whose server
		// redirects to https://, and the fix is to configure that URL.
		if resp.StatusCode >= 300 && resp.StatusCode < 400 {
			return fmt.Errorf("unexpected status code: %d (redirect to %q; set DAGSTER_GRAPHQL_ENDPOINT to that URL)",
				resp.StatusCode, resp.Header.Get("Location"))
		}
		return &statusError{code: resp.StatusCode, body: readErrorBody(resp.Body)}
	}

	body = http.MaxBytesReader(nil, resp.Body, maxResponseBytes)
	if client.debug {
		counter = &countingReader{r: body}
		body = counter
	}
	if err := json.NewDecoder(body).Decode(out); err != nil {
		if tooLarge, ok := errors.AsType[*http.MaxBytesError](err); ok {
			return fmt.Errorf("response body exceeds %d bytes; is DAGSTER_GRAPHQL_ENDPOINT pointing at a Dagster GraphQL endpoint?", tooLarge.Limit)
		}
		return fmt.Errorf("failed to decode response: %w", err)
	}

	return out.err()
}

// unexpectedUnionMember reports that a GraphQL union resolved to something
// other than the success type the caller can actually read.
//
// Dagster signals query-level failures through the union itself
// (PythonError, InvalidPipelineRunsFilterError, ...) rather than through
// GraphQL's top-level "errors" array. A failed query therefore decodes into
// a perfectly well-formed response whose result list is simply empty, which
// is indistinguishable from "there is nothing there" unless __typename is
// checked. Treating that as success used to let one transient Dagster error
// prune every accumulated series — known jobs, completed-run counters,
// last-run status, schedules, sensors — while the collector still returned
// nil and dagster_exporter_last_scrape_success kept reporting 1 (issue #69).
//
// Anything that isn't the expected success type is therefore an error,
// including an absent __typename: every query in queries/ selects
// __typename, so its absence means the response isn't the shape this code
// was written against and its emptiness can't be trusted either.
//
// stack is logged rather than folded into the error: it's multi-line, only
// useful for debugging, and the error itself is logged as a single line by
// the calling collector.
func unexpectedUnionMember(field, want, got, message string, stack []string) error {
	if len(stack) > 0 {
		log.Printf("dagster returned %s for %s:\n%s", got, field, strings.Join(stack, "\n"))
	}
	if got == "" {
		got = "a response with no __typename"
	}
	if message == "" {
		message = "(no message provided)"
	}
	return fmt.Errorf("%s returned %s instead of %s: %s", field, got, want, message)
}

// query sends request and decodes the reply into a T. It is the whole of a
// getX function for a query whose reply needs no check beyond the GraphQL
// errors doGraphQL already reads; the queries that do check something
// (a union's __typename, say) keep a function of their own.
func query[T any, P interface {
	*T
	graphQLResponse
}](ctx context.Context, request *GraphQLRequest, client dagsterClient) (*T, error) {
	var resp T
	if err := doGraphQL(ctx, request, client, P(&resp)); err != nil {
		return nil, err
	}
	return &resp, nil
}

type GraphQLRequest struct {
	Query     string                 `json:"query"`
	Variables map[string]interface{} `json:"variables,omitempty"`
}

// maxErrorBodyBytes bounds how much of a non-200 response is put in the error.
const maxErrorBodyBytes = 300

// statusError is a response with a status other than 200. Dagster's own
// failure to answer a query arrives as a 500 whose body says why, and the
// seed tells that apart from the server being unreachable.
type statusError struct {
	code int
	body string
}

func (e *statusError) Error() string {
	if e.body == "" {
		return fmt.Sprintf("unexpected status code: %d", e.code)
	}
	return fmt.Sprintf("unexpected status code: %d: %s", e.code, e.body)
}

// readErrorBody returns the start of an error response on one line, or "" when
// it cannot be read.
func readErrorBody(r io.Reader) string {
	b, err := io.ReadAll(io.LimitReader(r, maxErrorBodyBytes))
	if err != nil {
		return ""
	}
	return strings.Join(strings.Fields(string(b)), " ")
}
