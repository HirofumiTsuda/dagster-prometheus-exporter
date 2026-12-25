package collector

import (
	"context"
	"log"
	"maps"
	"slices"
	"strconv"
	"strings"

	"github.com/prometheus/client_golang/prometheus"
)

// assetMetadataEntry is the numeric metadata read from one asset's latest
// materialization.
type assetMetadataEntry struct {
	assetKey string
	// partition is the partition the materialization was for, empty when the
	// asset is not partitioned.
	partition string
	// timestamp is when the materialization happened, in seconds.
	timestamp float64
	values    map[string]float64
}

// SetAssetMetadataValues chooses the assets and metadata labels to export, as a
// map of asset key to labels (config.Load builds it from
// ASSET_METADATA_VALUES). Without it the asset_metadata collector asks Dagster
// nothing and exports nothing.
func (c *DagsterCollector) SetAssetMetadataValues(values map[string][]string) {
	c.assetMetadataValues = values
}

// CollectAssetMetadata reports the numeric metadata (a row count, a score) that
// an asset recorded on its latest materialization.
//
// Only the assets listed in ASSET_METADATA_VALUES are asked for, by key:
// Dagster reads each asset's latest event separately, so asking for all of
// them would cost in proportion to the number of assets, and exporting every
// label of every asset would grow the series count without a bound.
//
// For a partitioned asset the latest materialization is whichever partition
// ran last, and its key goes in the partition label. Only that one is read, so
// an asset has one series per label however many partitions it has: when
// another partition runs, the series is replaced rather than added to. That
// includes a re-run of an old partition, which moves it back.
func CollectAssetMetadata(ctx context.Context, c *DagsterCollector) error {
	if len(c.assetMetadataValues) == 0 {
		return nil
	}

	assetKeys := make([]AssetKeyPath, 0, len(c.assetMetadataValues))
	for _, assetKey := range slices.Sorted(maps.Keys(c.assetMetadataValues)) {
		assetKeys = append(assetKeys, strings.Split(assetKey, "/"))
	}

	resp, err := query[GraphQLAssetMetadataResponse](ctx, getAssetMetadataRequest(assetKeys), c.client)
	if err != nil {
		log.Printf("failed to collect asset metadata from dagster: %v", err)
		return err
	}

	var entries []assetMetadataEntry
	for _, node := range resp.Data.AssetNodes {
		assetKey := assetKeyLabel(node.AssetKey.Path)
		if len(node.AssetMaterializations) == 0 {
			continue
		}
		materialization := node.AssetMaterializations[0]
		timestampMillis, err := strconv.ParseFloat(materialization.Timestamp, 64)
		if err != nil {
			continue
		}

		wanted := c.assetMetadataValues[assetKey]
		values := make(map[string]float64)
		for _, entry := range materialization.MetadataEntries {
			if !slices.Contains(wanted, entry.Label) {
				continue
			}
			if entry.FloatValue != nil {
				values[entry.Label] = *entry.FloatValue
			} else if value, err := strconv.ParseFloat(entry.IntRepr, 64); err == nil {
				values[entry.Label] = value
			}
		}
		if len(values) == 0 {
			continue
		}
		var partition string
		if materialization.Partition != nil {
			partition = *materialization.Partition
		}
		entries = append(entries, assetMetadataEntry{assetKey: assetKey, partition: partition, timestamp: timestampMillis / 1000, values: values})
	}

	missing := missingAssetMetadata(c.assetMetadataValues, resp, entries)

	c.mutex.Lock()
	defer c.mutex.Unlock()

	c.assetMetadata = entries
	logNewlyMissing(c.assetMetadataMissing, missing)
	c.assetMetadataMissing = missing

	return nil
}

// missingAssetMetadata says, for each configured asset and label that gave no
// value, why. A mistyped name fails nothing: the scrape succeeds and the
// series is just not there, so the log is the one place that can say so.
func missingAssetMetadata(wanted map[string][]string, resp *GraphQLAssetMetadataResponse, entries []assetMetadataEntry) map[string]string {
	materialized := make(map[string]bool, len(resp.Data.AssetNodes))
	for _, node := range resp.Data.AssetNodes {
		materialized[assetKeyLabel(node.AssetKey.Path)] = len(node.AssetMaterializations) > 0
	}
	values := make(map[string]map[string]float64, len(entries))
	for _, entry := range entries {
		values[entry.assetKey] = entry.values
	}

	missing := make(map[string]string)
	for assetKey, labels := range wanted {
		hasMaterialization, exists := materialized[assetKey]
		switch {
		case !exists:
			missing[assetKey] = "Dagster has no asset with this key"
		case !hasMaterialization:
			missing[assetKey] = "the asset has no materialization yet"
		default:
			for _, label := range labels {
				if _, ok := values[assetKey][label]; !ok {
					missing[assetKey+" "+label] = "the latest materialization has no int or float metadata with this label"
				}
			}
		}
	}
	return missing
}

// logNewlyMissing logs what is missing now and was not, or not for the same
// reason, at the previous scrape, so a lasting mistake is one line and not one
// per scrape.
func logNewlyMissing(before, now map[string]string) {
	for _, name := range slices.Sorted(maps.Keys(now)) {
		if before[name] != now[name] {
			log.Printf("asset metadata: no series for %q: %s (ASSET_METADATA_VALUES)", name, now[name])
		}
	}
}

func reflectAssetMetadata(c *DagsterCollector, ch chan<- prometheus.Metric) {
	c.mutex.Lock()
	defer c.mutex.Unlock()

	for _, entry := range c.assetMetadata {
		ch <- prometheus.MustNewConstMetric(c.assetMetadataTimestampDesc, prometheus.GaugeValue, entry.timestamp, entry.assetKey, entry.partition)
		for label, value := range entry.values {
			ch <- prometheus.MustNewConstMetric(c.assetMetadataValueDesc, prometheus.GaugeValue, value, entry.assetKey, entry.partition, label)
		}
	}
}

// assetMetadataDescs holds the metric descriptors that asset_metadata.go exports.
type assetMetadataDescs struct {
	assetMetadataValueDesc     *prometheus.Desc
	assetMetadataTimestampDesc *prometheus.Desc
}

func newAssetMetadataDescs() assetMetadataDescs {
	return assetMetadataDescs{
		assetMetadataValueDesc: prometheus.NewDesc(
			"dagster_asset_metadata_value",
			"A numeric metadata value (int or float) recorded on an asset's latest materialization, for the asset keys and labels listed in ASSET_METADATA_VALUES. partition is the key of the partition materialized last, and empty for an asset that is not partitioned; re-running an old partition moves the series to it. Absent for an asset with no materialization, and a label the materialization lacks or records as something else (text, URL, NaN)",
			[]string{"asset_key", "partition", "label"},
			nil,
		),
		assetMetadataTimestampDesc: prometheus.NewDesc(
			"dagster_asset_metadata_timestamp_seconds",
			"Unix timestamp of the materialization the dagster_asset_metadata_value series of an asset were read from. Unlike the last-materialization timestamp, a failed run does not move it, so time() - metric is how long the values have been stale. Exported as a timestamp rather than an age so it is computed at query time, not frozen at scrape time",
			[]string{"asset_key", "partition"},
			nil,
		),
	}
}

func (d assetMetadataDescs) describe(ch chan<- *prometheus.Desc) {
	ch <- d.assetMetadataValueDesc
	ch <- d.assetMetadataTimestampDesc
}
