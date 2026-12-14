package config

import (
	"bytes"
	"crypto/x509"
	"encoding/pem"
	"log"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// configEnvVars is every environment variable Load reads. Tests blank them
// all out first so a variable that happens to be set in the developer's own
// shell can't change the result — an empty value is treated as unset by
// getEnvInt/getEnvDuration, so this is equivalent to a clean environment.
var configEnvVars = []string{
	"PORT",
	"DAGSTER_GRAPHQL_ENDPOINT",
	"DAGSTER_CLOUD_API_TOKEN",
	"DAGSTER_GRAPHQL_CA_FILE",
	"DAGSTER_SCRAPING_INTERVAL_SECONDS",
	"DAGSTER_SCRAPING_TIMEOUT_SECONDS",
	"RUNS_UPDATED_AFTER_SAFETY_MARGIN_MINUTES",
	"CACHE_TTL_MINUTES",
	"LOOKBACK_WINDOW_MINUTES",
	"RUNS_PAGE_SIZE",
	"LOG_LEVEL",
	"ASSET_STALE_STATUS_ENABLED",
	"JOB_TAG_LABELS",
	"ASSET_METADATA_VALUES",
}

func init() {
	for _, name := range ActiveCollectorNames(true) {
		prefix := strings.ToUpper(name)
		configEnvVars = append(configEnvVars,
			prefix+"_SCRAPING_INTERVAL_SECONDS",
			prefix+"_SCRAPING_TIMEOUT_SECONDS",
			prefix+"_ENABLED")
	}
}

func setEnv(t *testing.T, env map[string]string) {
	t.Helper()
	for _, key := range configEnvVars {
		t.Setenv(key, "")
	}
	for key, value := range env {
		t.Setenv(key, value)
	}
}

func TestLoadDefaults(t *testing.T) {
	setEnv(t, nil)

	cfg, err := Load()
	require.NoError(t, err)

	assert.Equal(t, 9101, cfg.Port)
	assert.Equal(t, "http://127.0.0.1:3000/graphql", cfg.DagsterGraphQLEndpoint)
	assert.Empty(t, cfg.DagsterCloudAPIToken, "no API token by default: OSS Dagster is unauthenticated")
	assert.Equal(t, 15*time.Second, cfg.DagsterScrapingInterval)
	assert.Equal(t, 10*time.Second, cfg.DagsterScrapingTimeout)
	assert.Equal(t, 5*time.Minute, cfg.RunsUpdatedAfterSafetyMargin)
	assert.Equal(t, 500, cfg.RunsPageSize)

	// Both of these are derived from the scraping interval rather than being
	// fixed values, which is easy to break by accident — see the comments on
	// cacheTTLScrapingIntervalMultiplier and LOOKBACK_WINDOW_MINUTES.
	assert.Equal(t, cacheTTLScrapingIntervalMultiplier*15*time.Second, cfg.CacheTTL)
	assert.Equal(t, 15*time.Second, cfg.LookbackWindow)
}

func TestLoadDerivedDefaultsFollowTheScrapingInterval(t *testing.T) {
	setEnv(t, map[string]string{"DAGSTER_SCRAPING_INTERVAL_SECONDS": "30"})

	cfg, err := Load()
	require.NoError(t, err)

	assert.Equal(t, 30*time.Second, cfg.DagsterScrapingInterval)
	assert.Equal(t, 30*time.Second, cfg.LookbackWindow, "lookback window should default to the scraping interval")
	assert.Equal(t, 10*time.Minute, cfg.CacheTTL, "cache TTL should default to 20x the scraping interval")
}

func TestLoadExplicitValuesOverrideDerivedDefaults(t *testing.T) {
	setEnv(t, map[string]string{
		"PORT":                                     "8080",
		"DAGSTER_GRAPHQL_ENDPOINT":                 "http://dagster.example:3000/graphql",
		"DAGSTER_CLOUD_API_TOKEN":                  "agent:troweprice:secret-token",
		"DAGSTER_SCRAPING_INTERVAL_SECONDS":        "30",
		"DAGSTER_SCRAPING_TIMEOUT_SECONDS":         "20",
		"RUNS_UPDATED_AFTER_SAFETY_MARGIN_MINUTES": "2",
		"CACHE_TTL_MINUTES":                        "60",
		"LOOKBACK_WINDOW_MINUTES":                  "120",
		"RUNS_PAGE_SIZE":                           "250",
	})

	cfg, err := Load()
	require.NoError(t, err)

	assert.Equal(t, 8080, cfg.Port)
	assert.Equal(t, "http://dagster.example:3000/graphql", cfg.DagsterGraphQLEndpoint)
	assert.Equal(t, "agent:troweprice:secret-token", cfg.DagsterCloudAPIToken)
	assert.Equal(t, 30*time.Second, cfg.DagsterScrapingInterval)
	assert.Equal(t, 20*time.Second, cfg.DagsterScrapingTimeout)
	assert.Equal(t, 2*time.Minute, cfg.RunsUpdatedAfterSafetyMargin)
	assert.Equal(t, 60*time.Minute, cfg.CacheTTL)
	assert.Equal(t, 120*time.Minute, cfg.LookbackWindow)
	assert.Equal(t, 250, cfg.RunsPageSize)
}

func TestLoadRejectsUnusableValues(t *testing.T) {
	tests := []struct {
		name string
		env  map[string]string
	}{
		{"port zero", map[string]string{"PORT": "0"}},
		{"port above the valid range", map[string]string{"PORT": "65536"}},
		{"port negative", map[string]string{"PORT": "-1"}},
		{"port not a number", map[string]string{"PORT": "not-a-number"}},

		// Zero used to slip past fetchRunPages' end-of-pagination check and
		// panic on results[-1].
		{"page size zero", map[string]string{"RUNS_PAGE_SIZE": "0"}},
		{"page size negative", map[string]string{"RUNS_PAGE_SIZE": "-1"}},

		// Zero panics time.NewTicker in startScrape.
		{"scraping interval zero", map[string]string{"DAGSTER_SCRAPING_INTERVAL_SECONDS": "0"}},
		{"scraping interval negative", map[string]string{"DAGSTER_SCRAPING_INTERVAL_SECONDS": "-15"}},

		{"scraping timeout zero", map[string]string{"DAGSTER_SCRAPING_TIMEOUT_SECONDS": "0"}},

		// Negative puts updatedAfter in the future, so the initial backfill
		// silently matches nothing.
		{"lookback window negative", map[string]string{"LOOKBACK_WINDOW_MINUTES": "-5"}},
		{"lookback window zero", map[string]string{"LOOKBACK_WINDOW_MINUTES": "0"}},

		{"cache TTL zero", map[string]string{"CACHE_TTL_MINUTES": "0"}},
		{"safety margin zero", map[string]string{"RUNS_UPDATED_AFTER_SAFETY_MARGIN_MINUTES": "0"}},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			setEnv(t, tc.env)

			cfg, err := Load()

			require.Error(t, err)
			assert.Nil(t, cfg)
			for key := range tc.env {
				assert.Contains(t, err.Error(), key,
					"the error should name the environment variable at fault, so the operator knows what to fix")
			}
		})
	}
}

func TestLoadRejectsCacheTTLShorterThanTwoIntervals(t *testing.T) {
	setEnv(t, map[string]string{
		"DAGSTER_SCRAPING_INTERVAL_SECONDS": "90",
		"CACHE_TTL_MINUTES":                 "1",
	})

	cfg, err := Load()

	require.Error(t, err)
	assert.Nil(t, cfg)
	assert.Contains(t, err.Error(), "CACHE_TTL_MINUTES")
	assert.Contains(t, err.Error(), "DAGSTER_SCRAPING_INTERVAL_SECONDS")
}

func TestLoadAcceptsCacheTTLOfTwoIntervals(t *testing.T) {
	setEnv(t, map[string]string{
		"DAGSTER_SCRAPING_INTERVAL_SECONDS": "30",
		"CACHE_TTL_MINUTES":                 "1",
	})

	cfg, err := Load()

	require.NoError(t, err)
	assert.Equal(t, time.Minute, cfg.CacheTTL)
	assert.Equal(t, 30*time.Second, cfg.DagsterScrapingInterval)
}

func TestLoadWarnsWhenTimeoutExceedsInterval(t *testing.T) {
	var buf bytes.Buffer
	log.SetOutput(&buf)
	t.Cleanup(func() { log.SetOutput(os.Stderr) })

	setEnv(t, map[string]string{
		"DAGSTER_SCRAPING_INTERVAL_SECONDS": "10",
		"DAGSTER_SCRAPING_TIMEOUT_SECONDS":  "30",
	})

	_, err := Load()
	require.NoError(t, err, "a timeout longer than the interval is unusual, not invalid")
	assert.Contains(t, buf.String(), "DAGSTER_SCRAPING_TIMEOUT_SECONDS")

	buf.Reset()
	setEnv(t, map[string]string{
		"DAGSTER_SCRAPING_INTERVAL_SECONDS": "30",
		"DAGSTER_SCRAPING_TIMEOUT_SECONDS":  "10",
	})

	_, err = Load()
	require.NoError(t, err)
	assert.Empty(t, buf.String(), "the usual timeout < interval case should be silent")
}

func TestLoadCollectorsInheritTheGlobalSchedule(t *testing.T) {
	setEnv(t, map[string]string{
		"DAGSTER_SCRAPING_INTERVAL_SECONDS": "30",
		"DAGSTER_SCRAPING_TIMEOUT_SECONDS":  "20",
	})

	cfg, err := Load()
	require.NoError(t, err)

	require.Len(t, cfg.Collectors, len(CollectorNames))
	for _, name := range CollectorNames {
		assert.Equal(t, CollectorSchedule{Interval: 30 * time.Second, Timeout: 20 * time.Second}, cfg.Collectors[name], name)
	}
}

func TestLoadRunsTheAgentsCollectorOnlyWithADagsterPlusToken(t *testing.T) {
	setEnv(t, nil)
	cfg, err := Load()
	require.NoError(t, err)
	assert.False(t, cfg.IsDagsterPlus)
	assert.NotContains(t, cfg.Collectors, "agents",
		"open-source Dagster has no agents field, so the collector would fail every scrape")

	setEnv(t, map[string]string{
		"DAGSTER_CLOUD_API_TOKEN":           "user:secret-token",
		"AGENTS_SCRAPING_INTERVAL_SECONDS":  "60",
		"DAGSTER_SCRAPING_INTERVAL_SECONDS": "15",
		"DAGSTER_SCRAPING_TIMEOUT_SECONDS":  "10",
		"AGENTS_SCRAPING_TIMEOUT_SECONDS":   "20",
	})
	cfg, err = Load()
	require.NoError(t, err)
	assert.True(t, cfg.IsDagsterPlus)
	assert.Equal(t, CollectorSchedule{Interval: 60 * time.Second, Timeout: 20 * time.Second}, cfg.Collectors["agents"])
	assert.Len(t, cfg.Collectors, len(CollectorNames)+1)
}

func TestLoadCollectorOverridesApplyToThatCollectorOnly(t *testing.T) {
	setEnv(t, map[string]string{
		"DAGSTER_SCRAPING_INTERVAL_SECONDS":           "15",
		"ASSET_STATUS_SCRAPING_INTERVAL_SECONDS":      "300",
		"ASSET_STATUS_SCRAPING_TIMEOUT_SECONDS":       "120",
		"DEFINITIONS_ROSTER_SCRAPING_TIMEOUT_SECONDS": "60",
	})

	cfg, err := Load()
	require.NoError(t, err)

	assert.Equal(t, CollectorSchedule{Interval: 300 * time.Second, Timeout: 120 * time.Second}, cfg.Collectors["asset_status"])
	assert.Equal(t, CollectorSchedule{Interval: 15 * time.Second, Timeout: 60 * time.Second}, cfg.Collectors["definitions_roster"],
		"overriding only the timeout keeps the global interval")
	assert.Equal(t, CollectorSchedule{Interval: 15 * time.Second, Timeout: 10 * time.Second}, cfg.Collectors["active_runs"])
}

func TestLoadLengthenedIntervalBecomesTheCollectorsTimeout(t *testing.T) {
	setEnv(t, map[string]string{
		"DAGSTER_SCRAPING_INTERVAL_SECONDS":      "15",
		"DAGSTER_SCRAPING_TIMEOUT_SECONDS":       "10",
		"ASSET_STATUS_SCRAPING_INTERVAL_SECONDS": "300",
		"ACTIVE_RUNS_SCRAPING_INTERVAL_SECONDS":  "5",
	})

	cfg, err := Load()
	require.NoError(t, err)

	assert.Equal(t, CollectorSchedule{Interval: 300 * time.Second, Timeout: 300 * time.Second}, cfg.Collectors["asset_status"],
		"a collector given a longer interval may use it, instead of the global timeout it has outgrown")
	assert.Equal(t, CollectorSchedule{Interval: 5 * time.Second, Timeout: 10 * time.Second}, cfg.Collectors["active_runs"],
		"a shorter interval never shortens the timeout")
}

func TestLoadRejectsUnusableCollectorOverrides(t *testing.T) {
	for _, env := range []map[string]string{
		{"ASSET_STATUS_SCRAPING_INTERVAL_SECONDS": "0"},
		{"ASSET_STATUS_SCRAPING_TIMEOUT_SECONDS": "-1"},
		{"ACTIVE_RUNS_SCRAPING_INTERVAL_SECONDS": "soon"},
	} {
		setEnv(t, env)
		_, err := Load()
		require.Error(t, err, "%v", env)
	}
}

func TestLoadCompletedRunsSettingsFollowItsOwnInterval(t *testing.T) {
	setEnv(t, map[string]string{
		"DAGSTER_SCRAPING_INTERVAL_SECONDS":        "15",
		"COMPLETED_RUNS_SCRAPING_INTERVAL_SECONDS": "60",
	})

	cfg, err := Load()
	require.NoError(t, err)
	assert.Equal(t, cacheTTLScrapingIntervalMultiplier*time.Minute, cfg.CacheTTL)
	assert.Equal(t, time.Minute, cfg.LookbackWindow)

	setEnv(t, map[string]string{
		"COMPLETED_RUNS_SCRAPING_INTERVAL_SECONDS": "60",
		"CACHE_TTL_MINUTES":                        "1",
	})
	_, err = Load()
	require.Error(t, err, "a 1m TTL is shorter than two 60s completed_runs intervals")
}

func TestLoadWarnsOnlyForOverriddenCollectorsWithTimeoutAboveInterval(t *testing.T) {
	var buf bytes.Buffer
	log.SetOutput(&buf)
	t.Cleanup(func() { log.SetOutput(os.Stderr) })

	setEnv(t, map[string]string{
		"ASSET_STATUS_SCRAPING_INTERVAL_SECONDS": "60",
		"ASSET_STATUS_SCRAPING_TIMEOUT_SECONDS":  "90",
	})

	_, err := Load()
	require.NoError(t, err)
	assert.Contains(t, buf.String(), "asset_status")
	assert.Equal(t, 1, strings.Count(buf.String(), "warning"), "other collectors inherit a sane schedule")
}

func TestLoadLogLevel(t *testing.T) {
	for value, want := range map[string]bool{"": false, "info": false, "debug": true, "DEBUG": true} {
		setEnv(t, map[string]string{"LOG_LEVEL": value})
		cfg, err := Load()
		require.NoError(t, err, value)
		assert.Equal(t, want, cfg.Debug, value)
	}

	setEnv(t, map[string]string{"LOG_LEVEL": "degub"})
	_, err := Load()
	require.ErrorContains(t, err, "LOG_LEVEL")
}

func TestLoadAssetStaleStatusEnabled(t *testing.T) {
	for value, want := range map[string]bool{"": true, "true": true, "TRUE": true, "false": false, "False": false} {
		setEnv(t, map[string]string{"ASSET_STALE_STATUS_ENABLED": value})
		cfg, err := Load()
		require.NoError(t, err, value)
		assert.Equal(t, !want, cfg.AssetStaleStatusDisabled, value)
	}

	setEnv(t, map[string]string{"ASSET_STALE_STATUS_ENABLED": "flase"})
	_, err := Load()
	require.ErrorContains(t, err, "ASSET_STALE_STATUS_ENABLED")
}

func TestLoadRunsEveryCollectorByDefault(t *testing.T) {
	setEnv(t, nil)
	cfg, err := Load()
	require.NoError(t, err)
	for _, name := range CollectorNames {
		assert.Contains(t, cfg.Collectors, name)
	}
}

func TestLoadCollectorEnabled(t *testing.T) {
	for value, want := range map[string]bool{"": true, "true": true, "TRUE": true, "false": false, "False": false} {
		setEnv(t, map[string]string{"ASSET_CHECKS_ENABLED": value})
		cfg, err := Load()
		require.NoError(t, err, value)
		_, running := cfg.Collectors["asset_checks"]
		assert.Equal(t, want, running, value)
		for _, name := range CollectorNames {
			if name != "asset_checks" {
				assert.Contains(t, cfg.Collectors, name, "only asset_checks is affected (%q)", value)
			}
		}
	}

	setEnv(t, map[string]string{"ASSET_CHECKS_ENABLED": "flase"})
	_, err := Load()
	require.ErrorContains(t, err, "ASSET_CHECKS_ENABLED")
}

func TestLoadTurnsOffSeveralCollectors(t *testing.T) {
	setEnv(t, map[string]string{
		"ASSET_CHECKS_ENABLED": "false",
		"BACKFILLS_ENABLED":    "false",
		"ACTIVE_RUNS_ENABLED":  "true",
	})
	cfg, err := Load()
	require.NoError(t, err)
	assert.NotContains(t, cfg.Collectors, "asset_checks")
	assert.NotContains(t, cfg.Collectors, "backfills")
	assert.Contains(t, cfg.Collectors, "active_runs")
	assert.Len(t, cfg.Collectors, len(CollectorNames)-2)
}

func TestLoadLogsEachTurnedOffCollectorOnce(t *testing.T) {
	var buf bytes.Buffer
	log.SetOutput(&buf)
	t.Cleanup(func() { log.SetOutput(os.Stderr) })

	setEnv(t, map[string]string{"ASSET_CHECKS_ENABLED": "false"})
	_, err := Load()
	require.NoError(t, err)
	assert.Equal(t, 1, strings.Count(buf.String(), "\n"), buf.String())
	assert.Contains(t, buf.String(), "collector asset_checks is turned off (ASSET_CHECKS_ENABLED=false)")

	buf.Reset()
	setEnv(t, nil)
	_, err = Load()
	require.NoError(t, err)
	assert.Empty(t, buf.String(), "nothing is logged while every collector is on")
}

func TestLoadWarnsAboutTheScheduleOfATurnedOffCollector(t *testing.T) {
	var buf bytes.Buffer
	log.SetOutput(&buf)
	t.Cleanup(func() { log.SetOutput(os.Stderr) })

	setEnv(t, map[string]string{
		"ASSET_CHECKS_ENABLED":                   "false",
		"ASSET_CHECKS_SCRAPING_INTERVAL_SECONDS": "86400",
	})
	_, err := Load()
	require.NoError(t, err, "a leftover override is harmless")
	assert.Contains(t, buf.String(), "warning: ASSET_CHECKS_SCRAPING_INTERVAL_SECONDS has no effect, because ASSET_CHECKS_ENABLED=false")
	assert.NotContains(t, buf.String(), "ASSET_CHECKS_SCRAPING_TIMEOUT_SECONDS", "only the variables that are set are named")
}

func TestLoadRejectsTurningOffTheDefinitionsRoster(t *testing.T) {
	setEnv(t, map[string]string{"DEFINITIONS_ROSTER_ENABLED": "false"})
	_, err := Load()
	require.ErrorContains(t, err, "DEFINITIONS_ROSTER_ENABLED")
	require.ErrorContains(t, err, "other collectors depend on it")

	setEnv(t, map[string]string{"DEFINITIONS_ROSTER_ENABLED": "true"})
	cfg, err := Load()
	require.NoError(t, err, "saying it is on is fine")
	assert.Contains(t, cfg.Collectors, "definitions_roster")
}

func TestLoadCompletedRunsSettingsAreValidatedWhenItIsTurnedOff(t *testing.T) {
	setEnv(t, map[string]string{
		"COMPLETED_RUNS_ENABLED":                   "false",
		"COMPLETED_RUNS_SCRAPING_INTERVAL_SECONDS": "60",
	})
	cfg, err := Load()
	require.NoError(t, err)
	assert.NotContains(t, cfg.Collectors, "completed_runs")
	assert.Equal(t, cacheTTLScrapingIntervalMultiplier*time.Minute, cfg.CacheTTL,
		"the derived defaults still follow its interval rather than a zero one")
}

func TestLoadAgentsEnabled(t *testing.T) {
	var buf bytes.Buffer
	log.SetOutput(&buf)
	t.Cleanup(func() { log.SetOutput(os.Stderr) })

	setEnv(t, map[string]string{"AGENTS_ENABLED": "flase"})
	_, err := Load()
	require.ErrorContains(t, err, "AGENTS_ENABLED", "a typo fails on open-source Dagster too")

	setEnv(t, map[string]string{"AGENTS_ENABLED": "false"})
	cfg, err := Load()
	require.NoError(t, err)
	assert.NotContains(t, cfg.Collectors, "agents")
	assert.Empty(t, buf.String(), "agents does not run without a Dagster+ token, so turning it off is not news")

	setEnv(t, map[string]string{"AGENTS_ENABLED": "false", "DAGSTER_CLOUD_API_TOKEN": "user:secret-token"})
	cfg, err = Load()
	require.NoError(t, err)
	assert.NotContains(t, cfg.Collectors, "agents")
	assert.Len(t, cfg.Collectors, len(CollectorNames))
	assert.Contains(t, buf.String(), "collector agents is turned off")
}

func TestChartKnowsEveryTurnableOffCollector(t *testing.T) {
	template, err := os.ReadFile(filepath.Join("..", "..", "charts", "dagster-prometheus-exporter", "templates", "configmap.yaml"))
	require.NoError(t, err)
	list := regexp.MustCompile(`\(has \$name \(list ([^)]*)\)\)`).FindSubmatch(template)
	require.NotNil(t, list, "configmap.yaml no longer has the list of names disabledCollectors accepts")

	var inChart []string
	for _, name := range regexp.MustCompile(`"([^"]+)"`).FindAllSubmatch(list[1], -1) {
		inChart = append(inChart, string(name[1]))
	}

	var want []string
	for _, name := range ActiveCollectorNames(true) {
		if name != requiredCollector {
			want = append(want, name)
		}
	}
	assert.ElementsMatch(t, want, inChart,
		"the list in configmap.yaml must be every collector except %s", requiredCollector)
}

// writeCAFile writes the certificate of a throwaway TLS server to a PEM file,
// and returns its path and the certificate.
func writeCAFile(t *testing.T) (string, *x509.Certificate) {
	t.Helper()
	ts := httptest.NewTLSServer(http.NotFoundHandler())
	t.Cleanup(ts.Close)
	cert := ts.Certificate()
	path := filepath.Join(t.TempDir(), "ca.pem")
	data := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: cert.Raw})
	require.NoError(t, os.WriteFile(path, data, 0o600))
	return path, cert
}

func TestLoadJobTagLabels(t *testing.T) {
	setEnv(t, nil)
	cfg, err := Load()
	require.NoError(t, err)
	assert.Empty(t, cfg.JobTagLabels)

	setEnv(t, map[string]string{"JOB_TAG_LABELS": "owner, team-name,,dagster/priority"})
	cfg, err = Load()
	require.NoError(t, err)
	assert.Equal(t, map[string]string{
		"owner":            "tag_owner",
		"team-name":        "tag_team_name",
		"dagster/priority": "tag_dagster_priority",
	}, cfg.JobTagLabels)

	setEnv(t, map[string]string{"JOB_TAG_LABELS": "owner, owner"})
	cfg, err = Load()
	require.NoError(t, err, "a repeated key is not ambiguous")
	assert.Equal(t, map[string]string{"owner": "tag_owner"}, cfg.JobTagLabels)

	setEnv(t, map[string]string{"JOB_TAG_LABELS": "team-name,team_name"})
	_, err = Load()
	require.ErrorContains(t, err, "JOB_TAG_LABELS", "different keys that come out as the same label")
}

func TestLoadAssetMetadataValues(t *testing.T) {
	setEnv(t, nil)
	cfg, err := Load()
	require.NoError(t, err)
	assert.Empty(t, cfg.AssetMetadataValues)

	setEnv(t, map[string]string{"ASSET_METADATA_VALUES": `{"orders": ["row_count", "accuracy", "row_count"], "dbt/customers": ["row_count"]}`})
	cfg, err = Load()
	require.NoError(t, err)
	assert.Equal(t, map[string][]string{
		"orders":        {"accuracy", "row_count"},
		"dbt/customers": {"row_count"},
	}, cfg.AssetMetadataValues, "labels of one asset are kept together, and a repeated one is not ambiguous")

	for name, value := range map[string]string{
		"not JSON":               `orders:row_count`,
		"not an object":          `["orders"]`,
		"labels not a list":      `{"orders": "row_count"}`,
		"no label":               `{"orders": []}`,
		"empty label":            `{"orders": [""]}`,
		"empty key":              `{"": ["row_count"]}`,
		"empty path segment":     `{"dbt//customers": ["row_count"]}`,
		"label that is not text": `{"orders": [1]}`,
	} {
		setEnv(t, map[string]string{"ASSET_METADATA_VALUES": value})
		_, err = Load()
		require.ErrorContains(t, err, "ASSET_METADATA_VALUES", name)
	}
}

func TestLoadTrustsTheCAInDagsterGraphQLCAFile(t *testing.T) {
	setEnv(t, nil)
	path, cert := writeCAFile(t)
	t.Setenv("DAGSTER_GRAPHQL_CA_FILE", path)

	cfg, err := Load()

	require.NoError(t, err)
	require.NotNil(t, cfg.GraphQLRootCAs)
	_, err = cert.Verify(x509.VerifyOptions{Roots: cfg.GraphQLRootCAs, DNSName: "example.com"})
	assert.NoError(t, err, "a certificate from the file should be trusted")
}

func TestLoadLeavesTheSystemRootsAloneWithoutACAFile(t *testing.T) {
	setEnv(t, nil)

	cfg, err := Load()

	require.NoError(t, err)
	assert.Nil(t, cfg.GraphQLRootCAs)
}

func TestLoadRejectsAnUnusableCAFile(t *testing.T) {
	notPEM := filepath.Join(t.TempDir(), "not-a-cert.pem")
	require.NoError(t, os.WriteFile(notPEM, []byte("this is not a certificate\n"), 0o600))

	tests := map[string]string{
		"missing file":              filepath.Join(t.TempDir(), "absent.pem"),
		"file without certificates": notPEM,
	}
	for name, path := range tests {
		t.Run(name, func(t *testing.T) {
			setEnv(t, nil)
			t.Setenv("DAGSTER_GRAPHQL_CA_FILE", path)

			_, err := Load()

			require.Error(t, err)
			assert.Contains(t, err.Error(), "DAGSTER_GRAPHQL_CA_FILE",
				"the error should name the variable that is wrong")
		})
	}
}
