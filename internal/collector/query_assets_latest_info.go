package collector

import _ "embed"

// GraphQLAssetsLatestInfoResponse is the shape of assetsLatestInfo, queried
// separately from assetNodes (see CollectAssetStatus) because it needs the
// asset keys assetNodes just returned.
//
// latestRun is nullable: an asset that has never had a materializing run
// attempted has no run to report a status for. assetMaterializations would
// answer a related but different question and can't stand in for this one —
// it only ever records successful events, so a run that failed before
// producing a materialization leaves no trace there at all (issue #56).
type GraphQLAssetsLatestInfoResponse struct {
	Data struct {
		AssetsLatestInfo []struct {
			AssetKey struct {
				Path AssetKeyPath `json:"path"`
			} `json:"assetKey"`
			LatestRun *struct {
				Status string `json:"status"`
				// EndTime is null while the run is still in progress
				// (issue #156), so it can't be a plain float64: that would
				// decode to 0 and report the asset as last materialized in
				// 1970.
				EndTime *float64 `json:"endTime"`
			} `json:"latestRun"`
		} `json:"assetsLatestInfo"`
	} `json:"data"`
	graphQLErrors
}

//go:embed queries/get_assets_latest_info.graphql
var assetsLatestInfoQuery string

// assetKeyInput is the wire shape GraphQL's AssetKeyInput expects: an object
// wrapping the path, not the bare array AssetKeyPath marshals to on its own.
type assetKeyInput struct {
	Path AssetKeyPath `json:"path"`
}

func getAssetsLatestInfoRequest(assetKeys []AssetKeyPath) *GraphQLRequest {
	inputs := make([]assetKeyInput, len(assetKeys))
	for i, path := range assetKeys {
		inputs[i] = assetKeyInput{Path: path}
	}
	return &GraphQLRequest{
		Query: assetsLatestInfoQuery,
		Variables: map[string]interface{}{
			"assetKeys": inputs,
		},
	}
}
