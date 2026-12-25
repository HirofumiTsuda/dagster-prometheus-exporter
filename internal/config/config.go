package config

import (
	"crypto/x509"
	"encoding/json"
	"fmt"
	"log"
	"math"
	"net/http"
	"os"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"
)

// CollectorNames lists every collector the exporter runs, in the names used
// for the collector label on the self-health metrics. Each one can override
// the global scraping interval and timeout through
// <NAME>_SCRAPING_INTERVAL_SECONDS / <NAME>_SCRAPING_TIMEOUT_SECONDS, and be
// turned off with <NAME>_ENABLED=false, where NAME is the collector name
// upper-cased (ASSET_STATUS, ...).
var CollectorNames = []string{
	"definitions_roster",
	"active_runs",
	"completed_runs",
	"code_location_status",
	"daemon_health",
	"asset_status",
	"asset_checks",
	"asset_metadata",
	"backfills",
	"op_pool_concurrency",
}

// DagsterPlusCollectorNames are the collectors that only make sense against
// Dagster+, because they read a field open-source Dagster does not have. They
// run only when DAGSTER_CLOUD_API_TOKEN is set: the token is how the exporter
// knows it is talking to Dagster+. Otherwise they would fail every scrape.
var DagsterPlusCollectorNames = []string{
	"agents",
}

// ActiveCollectorNames lists the collectors that run, in CollectorNames order
// followed by the Dagster+ ones when isDagsterPlus is true.
func ActiveCollectorNames(isDagsterPlus bool) []string {
	names := append([]string(nil), CollectorNames...)
	if isDagsterPlus {
		names = append(names, DagsterPlusCollectorNames...)
	}
	return names
}

// requiredCollector is the one collector <NAME>_ENABLED cannot turn off,
// because the others read what it fetches: active_runs reports idle jobs as 0
// from its job list, completed_runs keeps a job's series for as long as the
// roster has it, the last-run metrics are seeded per roster job, and the
// schedule, sensor, job tag and job automation metrics come from it directly.
// startScrape also fetches it before starting anything else.
const requiredCollector = "definitions_roster"

// CollectorSchedule is how often one collector scrapes and how long a single
// scrape of it may take.
type CollectorSchedule struct {
	Interval time.Duration
	Timeout  time.Duration
}

type Config struct {
	Port                   int
	DagsterGraphQLEndpoint string
	DagsterCloudAPIToken   string
	// IsDagsterPlus is true when DAGSTER_CLOUD_API_TOKEN is set: the token is how
	// the exporter knows it is talking to Dagster+.
	IsDagsterPlus                bool
	LookbackWindow               time.Duration
	CacheTTL                     time.Duration
	DagsterScrapingInterval      time.Duration
	DagsterScrapingTimeout       time.Duration
	RunsPageSize                 int
	RunsUpdatedAfterSafetyMargin time.Duration
	// Collectors holds the effective schedule of every collector in
	// ActiveCollectorNames that is not turned off by <NAME>_ENABLED=false:
	// its own override where set, else the global DagsterScrapingInterval /
	// DagsterScrapingTimeout. A collector missing from it never runs and has
	// no self-health series.
	Collectors map[string]CollectorSchedule
	// Debug is set by LOG_LEVEL=debug and turns on per-call GraphQL timing
	// logs.
	Debug bool
	// AssetStaleStatusDisabled is set by ASSET_STALE_STATUS_ENABLED=false,
	// which stops the asset_status collector from fetching
	// assetNodes.staleStatus. It is "disabled" here and in the collector so
	// that the zero value is the default behavior in both.
	AssetStaleStatusDisabled bool
	// GraphQLRootCAs is the pool the GraphQL client trusts, set from
	// DAGSTER_GRAPHQL_CA_FILE: the system roots plus the certificates in that
	// file. It is nil when the variable is unset, which leaves the client on
	// the system roots.
	GraphQLRootCAs *x509.CertPool
	// GraphQLHeaders are sent on every GraphQL request, from
	// DAGSTER_GRAPHQL_HEADERS. Nil when it is unset.
	GraphQLHeaders http.Header
	// JobTagLabels maps each job tag key listed in JOB_TAG_LABELS to the
	// label it is exported as on dagster_job_tags. It is empty when the
	// variable is unset, and dagster_job_tags then has no series.
	JobTagLabels map[string]string
	// AssetMetadataValues maps each asset key in ASSET_METADATA_VALUES to the
	// numeric metadata labels exported for it on dagster_asset_metadata_value.
	// It is empty when the variable is unset, and the asset_metadata
	// collector then asks Dagster nothing.
	AssetMetadataValues map[string][]string
}

// getEnvInt reads env var key as an int, returning def when it's unset, and
// rejects anything outside [minVal, maxVal].
//
// The range check is what keeps a bad value from turning into a confusing
// failure much later: RUNS_PAGE_SIZE=0 slips past fetchRunPages' end-of-
// pagination test and panics, and a PORT outside the valid range only shows
// up as a ListenAndServe failure that never names the env var responsible.
// Failing here means the error says which setting is wrong.
func getEnvInt(key string, def, minVal, maxVal int) (int, error) {
	val := os.Getenv(key)
	if val == "" {
		return def, nil
	}
	n, err := strconv.Atoi(val)
	if err != nil {
		return 0, fmt.Errorf("invalid %s value: %w", key, err)
	}
	if n < minVal || n > maxVal {
		return 0, fmt.Errorf("invalid %s value: %d is outside the allowed range [%d, %d]", key, n, minVal, maxVal)
	}
	return n, nil
}

// getEnvDuration reads env var key as an int count of unit and converts it
// to a time.Duration, returning def unchanged when the var is unset (def may
// be expressed in a different unit than unit).
//
// Zero and negative values are rejected, because every setting read through
// here breaks something downstream at those values:
// DAGSTER_SCRAPING_INTERVAL_SECONDS=0 panics time.NewTicker, and a negative
// LOOKBACK_WINDOW_MINUTES puts updatedAfter in the future so the initial
// backfill silently matches nothing.
func getEnvDuration(key string, unit time.Duration, def time.Duration) (time.Duration, error) {
	val := os.Getenv(key)
	if val == "" {
		return def, nil
	}
	n, err := strconv.Atoi(val)
	if err != nil {
		return 0, fmt.Errorf("invalid %s value: %w", key, err)
	}
	d := time.Duration(n) * unit
	if d <= 0 {
		return 0, fmt.Errorf("invalid %s value: %d (must be positive)", key, n)
	}
	return d, nil
}

// processedRuns entries are touched (their TTL refreshed) on every scrape
// that still finds a run relevant, so the TTL only needs to survive
// consecutive missed/failed scrapes rather than any particular data-related
// window. Defaulting it to a multiple of the scraping interval — rather than
// an unrelated fixed value — means it tolerates about the same span as
// RunsUpdatedAfterSafetyMargin's default (20 x 15s = 5m) worth of scrape
// failures before risking a double count.
const cacheTTLScrapingIntervalMultiplier = 20

// Load reads the exporter's configuration from environment variables,
// applying defaults for anything unset and rejecting values that can't work.
func Load() (*Config, error) {
	port, err := getEnvInt("PORT", 9101, 1, 65535)
	if err != nil {
		return nil, err
	}

	dagsterGraphQLEndpoint := os.Getenv("DAGSTER_GRAPHQL_ENDPOINT")
	if dagsterGraphQLEndpoint == "" {
		dagsterGraphQLEndpoint = "http://127.0.0.1:3000/graphql"
	}

	// Optional, and empty by default: OSS Dagster's GraphQL API is
	// unauthenticated, so the common case sets nothing here and no auth
	// header is sent (see doGraphQL). It's required only for Dagster+, whose
	// per-deployment GraphQL endpoint
	// (https://<org>.dagster.cloud/<deployment>/graphql) rejects every
	// request without a Dagster-Cloud-Api-Token header. Read from the
	// environment rather than a flag so the token isn't exposed in the
	// process's argv/command line.
	dagsterCloudAPIToken := os.Getenv("DAGSTER_CLOUD_API_TOKEN")
	isDagsterPlus := dagsterCloudAPIToken != ""

	dagsterScrapingInterval, err := getEnvDuration("DAGSTER_SCRAPING_INTERVAL_SECONDS", time.Second, 15*time.Second)
	if err != nil {
		return nil, err
	}

	dagsterScrapingTimeout, err := getEnvDuration("DAGSTER_SCRAPING_TIMEOUT_SECONDS", time.Second, 10*time.Second)
	if err != nil {
		return nil, err
	}

	collectors, err := loadCollectorSchedules(ActiveCollectorNames(isDagsterPlus), dagsterScrapingInterval, dagsterScrapingTimeout)
	if err != nil {
		return nil, err
	}

	// Read every collector's switch, the Dagster+ ones included, so a typo
	// fails the same way whichever Dagster the exporter points at.
	disabled, err := loadDisabledCollectors(ActiveCollectorNames(true))
	if err != nil {
		return nil, err
	}

	// The settings below tune completed_runs, the only collector whose
	// correctness depends on how often it runs, so they follow its interval
	// rather than the global one.
	completedRunsInterval := collectors["completed_runs"].Interval

	runsUpdatedAfterSafetyMargin, err := getEnvDuration("RUNS_UPDATED_AFTER_SAFETY_MARGIN_MINUTES", time.Minute, 5*time.Minute)
	if err != nil {
		return nil, err
	}

	cacheTTL, err := getEnvDuration("CACHE_TTL_MINUTES", time.Minute, cacheTTLScrapingIntervalMultiplier*completedRunsInterval)
	if err != nil {
		return nil, err
	}
	// processedRuns refreshes TTL on hit, so a run is counted twice only when
	// scrapes fail for longer than the TTL. Require the TTL to cover at least
	// two intervals so a single missed scrape cannot expire the entry.
	if cacheTTL < 2*completedRunsInterval {
		return nil, fmt.Errorf("invalid CACHE_TTL_MINUTES value: %v is shorter than 2 * the completed_runs scraping interval (%v, from DAGSTER_SCRAPING_INTERVAL_SECONDS or COMPLETED_RUNS_SCRAPING_INTERVAL_SECONDS); a TTL that short can double-count completed runs after a missed scrape", cacheTTL, completedRunsInterval)
	}

	// Completed runs are fetched incrementally after the first scrape (see
	// CollectCompletedRuns), so LookbackWindow only matters for the initial
	// backfill on startup. Defaulting it to the scraping interval avoids
	// dumping a large batch of historical runs into the counters at t=0.
	lookbackWindow, err := getEnvDuration("LOOKBACK_WINDOW_MINUTES", time.Minute, completedRunsInterval)
	if err != nil {
		return nil, err
	}

	// Dropped only now, so the settings above still follow completed_runs'
	// interval when it is turned off: they are validated the same either way.
	removeDisabledCollectors(collectors, disabled)

	// The upper bound is MaxInt32 because GraphQL's Int is 32-bit: a larger
	// value can't be represented as the query's limit variable anyway.
	runsPageSize, err := getEnvInt("RUNS_PAGE_SIZE", 500, 1, math.MaxInt32)
	if err != nil {
		return nil, err
	}

	debug, err := loadDebug()
	if err != nil {
		return nil, err
	}

	assetStaleStatus, err := getEnvBool("ASSET_STALE_STATUS_ENABLED", true)
	if err != nil {
		return nil, err
	}

	graphQLRootCAs, err := loadGraphQLRootCAs()
	if err != nil {
		return nil, err
	}

	graphQLHeaders, err := loadGraphQLHeaders(dagsterCloudAPIToken)
	if err != nil {
		return nil, err
	}

	jobTagLabels, err := loadJobTagLabels()
	if err != nil {
		return nil, err
	}

	assetMetadataValues, err := loadAssetMetadataValues()
	if err != nil {
		return nil, err
	}

	return &Config{
		Port:                         port,
		DagsterGraphQLEndpoint:       dagsterGraphQLEndpoint,
		DagsterCloudAPIToken:         dagsterCloudAPIToken,
		IsDagsterPlus:                isDagsterPlus,
		LookbackWindow:               lookbackWindow,
		CacheTTL:                     cacheTTL,
		DagsterScrapingInterval:      dagsterScrapingInterval,
		DagsterScrapingTimeout:       dagsterScrapingTimeout,
		RunsPageSize:                 runsPageSize,
		RunsUpdatedAfterSafetyMargin: runsUpdatedAfterSafetyMargin,
		Collectors:                   collectors,
		Debug:                        debug,
		AssetStaleStatusDisabled:     !assetStaleStatus,
		GraphQLRootCAs:               graphQLRootCAs,
		GraphQLHeaders:               graphQLHeaders,
		JobTagLabels:                 jobTagLabels,
		AssetMetadataValues:          assetMetadataValues,
	}, nil
}

// invalidLabelNameChars matches every character a Prometheus label name can't
// contain.
var invalidLabelNameChars = regexp.MustCompile(`[^a-zA-Z0-9_]`)

// loadJobTagLabels reads JOB_TAG_LABELS, a comma-separated list of Dagster job
// tag keys, and maps each key to its label on dagster_job_tags: "tag_" plus
// the key with every character a label name can't contain replaced by "_".
// That is kube-state-metrics' convention for kube_pod_labels, so owner becomes
// tag_owner and dagster/priority becomes tag_dagster_priority.
//
// A repeated key is skipped. Two different keys that come out as the same label
// (team-name and team_name) are rejected instead of one silently shadowing the
// other.
func loadJobTagLabels() (map[string]string, error) {
	labels := make(map[string]string)
	keyByLabel := make(map[string]string)
	for key := range strings.SplitSeq(os.Getenv("JOB_TAG_LABELS"), ",") {
		key = strings.TrimSpace(key)
		if _, seen := labels[key]; seen || key == "" {
			continue
		}
		label := "tag_" + invalidLabelNameChars.ReplaceAllString(key, "_")
		if other, ok := keyByLabel[label]; ok {
			return nil, fmt.Errorf("invalid JOB_TAG_LABELS value: tags %q and %q would both be exported as label %q", other, key, label)
		}
		keyByLabel[label] = key
		labels[key] = label
	}
	return labels, nil
}

// loadAssetMetadataValues reads ASSET_METADATA_VALUES, a JSON object from an
// asset key to the metadata labels to export for it:
//
//	{"orders": ["row_count", "accuracy"], "dbt/customers": ["row_count"]}
//
// It is JSON rather than a flat list so that several labels of one asset sit
// together, and so no character in an asset key or a label can collide with a
// separator. A key is the path segments joined by "/", as in the asset_key
// label. Anything malformed is rejected at startup: a typo that silently
// exported nothing would look like an asset with no data.
func loadAssetMetadataValues() (map[string][]string, error) {
	raw := strings.TrimSpace(os.Getenv("ASSET_METADATA_VALUES"))
	if raw == "" {
		return nil, nil
	}

	var parsed map[string][]string
	if err := json.Unmarshal([]byte(raw), &parsed); err != nil {
		return nil, fmt.Errorf("invalid ASSET_METADATA_VALUES value: want a JSON object from an asset key to a list of metadata labels: %w", err)
	}

	values := make(map[string][]string, len(parsed))
	for assetKey, labels := range parsed {
		if slices.Contains(strings.Split(assetKey, "/"), "") {
			return nil, fmt.Errorf("invalid ASSET_METADATA_VALUES value: asset key %q has an empty path segment", assetKey)
		}
		if len(labels) == 0 {
			return nil, fmt.Errorf("invalid ASSET_METADATA_VALUES value: asset %q lists no metadata label", assetKey)
		}
		for _, label := range labels {
			if label == "" {
				return nil, fmt.Errorf("invalid ASSET_METADATA_VALUES value: asset %q lists an empty metadata label", assetKey)
			}
		}
		values[assetKey] = slices.Compact(slices.Sorted(slices.Values(labels)))
	}
	return values, nil
}

// loadGraphQLRootCAs builds the trust pool for DAGSTER_GRAPHQL_CA_FILE, a PEM
// file of the certificates that sign the GraphQL endpoint's certificate, for
// an endpoint served under a private CA. It returns nil when the variable is
// unset.
//
// The file is added to the system roots rather than replacing them, so an
// endpoint behind a public CA keeps working with the same setting.
//
// There is no option to skip verification. The Dagster+ token goes out on
// every request, so an unverified connection would hand it to anyone on the
// path, and a CA file fixes the same problem without that cost.
//
// A bad file fails here, at startup, with the variable named, instead of as a
// TLS error on every scrape.
func loadGraphQLRootCAs() (*x509.CertPool, error) {
	path := os.Getenv("DAGSTER_GRAPHQL_CA_FILE")
	if path == "" {
		return nil, nil //nolint:nilnil // unset means "use the system roots", not an error
	}
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("invalid DAGSTER_GRAPHQL_CA_FILE value: %w", err)
	}
	pool, err := x509.SystemCertPool()
	if err != nil {
		pool = x509.NewCertPool()
	}
	if !pool.AppendCertsFromPEM(data) {
		return nil, fmt.Errorf("invalid DAGSTER_GRAPHQL_CA_FILE value: %q contains no PEM certificate", path)
	}
	return pool, nil
}

// loadCollectorSchedules resolves every collector's interval and timeout:
// its <NAME>_SCRAPING_*_SECONDS override if set, else the global value.
//
// A collector's scrapes run serially, so a timeout longer than its interval
// lets one slow scrape push the next tick back and stretch the effective
// interval. That isn't invalid -- waiting longer on a temporarily slow
// Dagster is a reasonable thing to want -- so this warns rather than errors,
// just so it doesn't happen unnoticed.
func loadCollectorSchedules(names []string, interval, timeout time.Duration) (map[string]CollectorSchedule, error) {
	// Collectors that inherit both global values share the global warning
	// below instead of each repeating it.
	if timeout > interval {
		log.Printf("warning: DAGSTER_SCRAPING_TIMEOUT_SECONDS (%v) is longer than DAGSTER_SCRAPING_INTERVAL_SECONDS (%v); a slow scrape will stretch the effective interval",
			timeout, interval)
	}

	schedules := make(map[string]CollectorSchedule, len(names))
	for _, name := range names {
		prefix := strings.ToUpper(name)

		collectorInterval, err := getEnvDuration(prefix+"_SCRAPING_INTERVAL_SECONDS", time.Second, interval)
		if err != nil {
			return nil, err
		}
		// A collector given a longer interval than the global timeout may use
		// that interval as its budget, unless it sets its own timeout: an
		// interval is lengthened for a heavy query, which keeps growing with
		// the deployment until it outgrows the global timeout and serves only
		// stale state. Scrapes never overlap, so this cannot stretch the
		// interval.
		collectorTimeoutDefault := timeout
		if collectorInterval != interval {
			collectorTimeoutDefault = max(timeout, collectorInterval)
		}
		collectorTimeout, err := getEnvDuration(prefix+"_SCRAPING_TIMEOUT_SECONDS", time.Second, collectorTimeoutDefault)
		if err != nil {
			return nil, err
		}

		overridden := collectorInterval != interval || collectorTimeout != timeout
		if overridden && collectorTimeout > collectorInterval {
			log.Printf("warning: the %s scraping timeout (%v) is longer than its scraping interval (%v); a slow scrape will stretch the effective interval",
				name, collectorTimeout, collectorInterval)
		}
		schedules[name] = CollectorSchedule{Interval: collectorInterval, Timeout: collectorTimeout}
	}
	return schedules, nil
}

// loadDisabledCollectors reads <NAME>_ENABLED for every name in names and
// returns the ones set to false, in names order. Turning off requiredCollector
// is rejected rather than ignored, so the setting never silently does nothing.
func loadDisabledCollectors(names []string) ([]string, error) {
	var disabled []string
	for _, name := range names {
		key := strings.ToUpper(name) + "_ENABLED"
		enabled, err := getEnvBool(key, true)
		if err != nil {
			return nil, err
		}
		if enabled {
			continue
		}
		if name == requiredCollector {
			return nil, fmt.Errorf("invalid %s value: %s cannot be turned off, because the other collectors depend on it (active_runs, completed_runs and the last-run, schedule, sensor and job metrics all read the jobs it lists)", key, name)
		}
		disabled = append(disabled, name)
	}
	return disabled, nil
}

// removeDisabledCollectors skips a Dagster+ collector that has no schedule
// rather than logging it as turned off: the exporter is not talking to
// Dagster+, so it was never going to run.
func removeDisabledCollectors(schedules map[string]CollectorSchedule, disabled []string) {
	for _, name := range disabled {
		if _, ok := schedules[name]; !ok {
			continue
		}
		delete(schedules, name)
		prefix := strings.ToUpper(name)
		log.Printf("collector %s is turned off (%s_ENABLED=false): it will not scrape Dagster, and its metrics and self-health series are absent", name, prefix)
		for _, suffix := range []string{"_SCRAPING_INTERVAL_SECONDS", "_SCRAPING_TIMEOUT_SECONDS"} {
			if os.Getenv(prefix+suffix) != "" {
				log.Printf("warning: %s%s has no effect, because %s_ENABLED=false", prefix, suffix, prefix)
			}
		}
	}
}

// getEnvBool reads env var key as a bool ("true" or "false", any case),
// returning def when it's unset. Anything else is rejected, so a typo like
// ASSET_STALE_STATUS_ENABLED=flase doesn't silently keep the default.
func getEnvBool(key string, def bool) (bool, error) {
	val := os.Getenv(key)
	if val == "" {
		return def, nil
	}
	switch strings.ToLower(val) {
	case "true":
		return true, nil
	case "false":
		return false, nil
	default:
		return false, fmt.Errorf("invalid %s value: %q (must be true or false)", key, val)
	}
}

// loadDebug reads LOG_LEVEL, which is either "info" (the default) or "debug".
// Anything else is rejected rather than silently ignored, so a typo like
// LOG_LEVEL=degub doesn't leave the user wondering why nothing is logged.
func loadDebug() (bool, error) {
	switch level := strings.ToLower(os.Getenv("LOG_LEVEL")); level {
	case "", "info":
		return false, nil
	case "debug":
		return true, nil
	default:
		return false, fmt.Errorf("invalid LOG_LEVEL value: %q (must be info or debug)", level)
	}
}
