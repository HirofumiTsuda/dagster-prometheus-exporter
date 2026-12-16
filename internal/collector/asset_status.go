package collector

import (
	"context"
	"log"
	"strings"

	"github.com/prometheus/client_golang/prometheus"
)

// assetStatusEntry is one asset's most recently observed state.
type assetStatusEntry struct {
	// staleStatus is "" when Dagster reports no stale status for this asset
	// (the field is nullable in the schema) — no dagster_asset_stale_status
	// series is emitted for it.
	staleStatus string
	// lastMaterializationStatus is "" when the asset has never had a run —
	// no dagster_asset_last_materialization_status series is emitted for it.
	lastMaterializationStatus string
	// lastMaterializationTimestamp is the end time of the asset's most recent
	// run that has finished. It's only meaningful when
	// hasLastMaterializationTimestamp is set: while the latest run is still
	// in progress its endTime is null, and the previous scrape's value is
	// carried over instead (issue #156). With nothing to carry over (the
	// exporter started mid-run), no dagster_asset_last_materialization_timestamp_seconds
	// series is emitted until the run finishes.
	lastMaterializationTimestamp    float64
	hasLastMaterializationTimestamp bool
}

// CollectAssetStatus reports each asset's staleness and the outcome of its
// most recent materializing run.
//
// This is two GraphQL round trips rather than one: assetNodes (every asset
// currently defined, across every code location, in one fetch — like
// repositoriesOrError but without a repositorySelector or per-location
// union) has to run first, because assetsLatestInfo needs the asset keys it
// returns as input. Neither field is reachable via repositoriesOrError, so
// this is its own collector — the same reasoning as
// CollectCodeLocationStatus and CollectDaemonHealth.
//
// assetNodes.staleStatus alone can't answer "did the last run succeed":
// staleStatus is derived from assetMaterializations, which only ever
// records successful events. A run that fails before producing a
// materialization leaves an asset looking exactly like one that has simply
// never run (see issue #56's investigation notes). Only
// assetsLatestInfo.latestRun.status distinguishes the two, hence the second
// query.
func CollectAssetStatus(ctx context.Context, c *DagsterCollector) error {
	nodesReq := getAssetNodesRequest(!c.assetStaleStatusDisabled)
	nodesResp, err := query[GraphQLAssetNodesResponse](ctx, nodesReq, c.client)
	if err != nil {
		log.Printf("failed to collect asset nodes from dagster: %v", err)
		return err
	}

	entries := make(map[string]assetStatusEntry, len(nodesResp.Data.AssetNodes))
	assetKeys := make([]AssetKeyPath, 0, len(nodesResp.Data.AssetNodes))
	for _, node := range nodesResp.Data.AssetNodes {
		var entry assetStatusEntry
		// Dagster answers a partitioned asset's staleStatus with FRESH when no
		// partition is given, whatever its partitions' state is. Emitting
		// that would claim a freshness nobody computed, so it is left out.
		// Per-partition status (staleStatusByPartition) would be one series
		// per partition, which is too many for assets with many of them.
		if node.StaleStatus != nil && !node.IsPartitioned {
			entry.staleStatus = *node.StaleStatus
		}
		entries[assetKeyLabel(node.AssetKey.Path)] = entry
		assetKeys = append(assetKeys, node.AssetKey.Path)
	}

	// The previous scrape's entries, for carrying a finished run's end time
	// over while the next run is in progress. CollectAssetStatus replaces
	// c.assetStatus wholesale rather than mutating it, so reading the old map
	// after releasing the lock is safe.
	c.mutex.Lock()
	previous := c.assetStatus
	c.mutex.Unlock()

	// No assets defined anywhere: skip the second query rather than ask
	// assetsLatestInfo for an empty key list.
	if len(assetKeys) > 0 {
		infoReq := getAssetsLatestInfoRequest(assetKeys)
		infoResp, err := query[GraphQLAssetsLatestInfoResponse](ctx, infoReq, c.client)
		if err != nil {
			log.Printf("failed to collect assets latest info from dagster: %v", err)
			return err
		}

		for _, info := range infoResp.Data.AssetsLatestInfo {
			if info.LatestRun == nil {
				continue
			}
			key := assetKeyLabel(info.AssetKey.Path)
			entry := entries[key]
			entry.lastMaterializationStatus = info.LatestRun.Status
			if info.LatestRun.EndTime != nil {
				entry.lastMaterializationTimestamp = *info.LatestRun.EndTime
				entry.hasLastMaterializationTimestamp = true
			} else if prev, ok := previous[key]; ok && prev.hasLastMaterializationTimestamp {
				entry.lastMaterializationTimestamp = prev.lastMaterializationTimestamp
				entry.hasLastMaterializationTimestamp = true
			}
			entries[key] = entry
		}
	}

	c.mutex.Lock()
	defer c.mutex.Unlock()

	c.assetStatus = entries

	return nil
}

// assetKeyLabel joins an asset key's path segments into a single Prometheus
// label value, e.g. ["my_dbt_project", "customers"] becomes
// "my_dbt_project/customers" — the same separator Dagster's own UI uses to
// render an asset key.
func assetKeyLabel(path AssetKeyPath) string {
	return strings.Join(path, "/")
}

// reflectAssetStatus emits dagster_asset_stale_status,
// dagster_asset_last_materialization_status, and
// dagster_asset_last_materialization_timestamp_seconds from a single locked
// pass over c.assetStatus, the same reasoning as reflectDaemonHealth: all
// three come from one entry per asset.
func reflectAssetStatus(c *DagsterCollector, ch chan<- prometheus.Metric) {
	c.mutex.Lock()
	defer c.mutex.Unlock()

	for assetKey, entry := range c.assetStatus {
		if entry.staleStatus != "" {
			ch <- prometheus.MustNewConstMetric(
				c.assetStaleStatusDesc,
				prometheus.GaugeValue,
				1,
				assetKey,
				strings.ToLower(entry.staleStatus),
			)
		}

		if entry.lastMaterializationStatus != "" {
			ch <- prometheus.MustNewConstMetric(
				c.assetLastMaterializationStatusDesc,
				prometheus.GaugeValue,
				1,
				assetKey,
				strings.ToLower(entry.lastMaterializationStatus),
			)
		}

		if entry.hasLastMaterializationTimestamp {
			ch <- prometheus.MustNewConstMetric(
				c.assetLastMaterializationTimestampDesc,
				prometheus.GaugeValue,
				entry.lastMaterializationTimestamp,
				assetKey,
			)
		}
	}
}

// assetStatusDescs holds the metric descriptors that asset_status.go exports.
type assetStatusDescs struct {
	assetStaleStatusDesc                  *prometheus.Desc
	assetLastMaterializationStatusDesc    *prometheus.Desc
	assetLastMaterializationTimestampDesc *prometheus.Desc
}

func newAssetStatusDescs() assetStatusDescs {
	return assetStatusDescs{
		assetStaleStatusDesc: prometheus.NewDesc(
			"dagster_asset_stale_status",
			"Whether an asset's data is missing, stale, or fresh (value is always 1; status is carried in the status label, one of missing/stale/fresh). Absent for an asset Dagster reports no computable stale status for, and for a partitioned asset (Dagster only computes it per partition)",
			[]string{"asset_key", "status"},
			nil,
		),
		assetLastMaterializationStatusDesc: prometheus.NewDesc(
			"dagster_asset_last_materialization_status",
			"Status of an asset's most recent materializing run (value is always 1; status is carried in the status label). Absent for an asset that has never had a run — unlike stale status, this is derived from the run itself rather than assetMaterializations, so a run that fails before producing a materialization still shows up here (see docs/metrics.md)",
			[]string{"asset_key", "status"},
			nil,
		),
		assetLastMaterializationTimestampDesc: prometheus.NewDesc(
			"dagster_asset_last_materialization_timestamp_seconds",
			"Unix timestamp (endTime) of an asset's most recent materializing run, regardless of whether it succeeded. Absent for an asset that has never had a run -- the same run this comes from also drives the last-materialization status metric. Exported as a timestamp rather than an age so staleness is computed at query time (time() - metric), not frozen at scrape time",
			[]string{"asset_key"},
			nil,
		),
	}
}

func (d assetStatusDescs) describe(ch chan<- *prometheus.Desc) {
	ch <- d.assetStaleStatusDesc
	ch <- d.assetLastMaterializationStatusDesc
	ch <- d.assetLastMaterializationTimestampDesc
}
