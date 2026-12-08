package collector

import _ "embed"

// AssetKeyPath is a Dagster asset key: an ordered path (e.g. a dbt project
// and model name), not a single string. assetKeyLabel joins it into the
// Prometheus label value.
type AssetKeyPath []string

// GraphQLAssetNodesResponse is the shape of assetNodes: every asset
// currently defined, across every code location, in one fetch — unlike
// repositoriesOrError, assetNodes takes no repositorySelector and isn't
// nested under a per-location union, so there's no __typename to check here
// (the same reasoning as GraphQLDaemonHealthResponse).
//
// staleStatus is nullable in the schema (an asset can have no computable
// staleness, e.g. one with no defined freshness policy or partitions
// Dagster hasn't evaluated yet), hence the pointer.
type GraphQLAssetNodesResponse struct {
	Data struct {
		AssetNodes []struct {
			AssetKey struct {
				Path AssetKeyPath `json:"path"`
			} `json:"assetKey"`
			IsPartitioned bool    `json:"isPartitioned"`
			StaleStatus   *string `json:"staleStatus"`
		} `json:"assetNodes"`
	} `json:"data"`
	graphQLErrors
}

//go:embed queries/get_asset_nodes.graphql
var assetNodesQuery string

// assetKeysQuery is assetNodesQuery without staleStatus (and the isPartitioned
// that only qualifies it), for when ASSET_STALE_STATUS_ENABLED=false. It
// decodes into the same response type, with those two fields left zero.
//
//go:embed queries/get_asset_keys.graphql
var assetKeysQuery string

func getAssetNodesRequest(withStaleStatus bool) *GraphQLRequest {
	if !withStaleStatus {
		return &GraphQLRequest{Query: assetKeysQuery}
	}
	return &GraphQLRequest{
		Query: assetNodesQuery,
	}
}
