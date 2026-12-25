package config

import (
	"net/http"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestLoadGraphQLHeadersUnset(t *testing.T) {
	t.Setenv("DAGSTER_GRAPHQL_HEADERS", "")

	headers, err := loadGraphQLHeaders("")

	require.NoError(t, err)
	assert.Nil(t, headers)
}

func TestLoadGraphQLHeaders(t *testing.T) {
	t.Setenv("DAGSTER_GRAPHQL_HEADERS", `{"authorization": "Bearer abc", "X-Team": "data"}`)

	headers, err := loadGraphQLHeaders("")

	require.NoError(t, err)
	assert.Equal(t, http.Header{"Authorization": {"Bearer abc"}, "X-Team": {"data"}}, headers)
}

func TestLoadGraphQLHeadersAllowsTheDagsterPlusHeaderWithoutItsVariable(t *testing.T) {
	t.Setenv("DAGSTER_GRAPHQL_HEADERS", `{"Dagster-Cloud-Api-Token": "abc"}`)

	headers, err := loadGraphQLHeaders("")

	require.NoError(t, err)
	assert.Equal(t, "abc", headers.Get("Dagster-Cloud-Api-Token"))
}

func TestLoadGraphQLHeadersRejects(t *testing.T) {
	const secret = "s3cr3t"
	tests := map[string]struct{ raw, token string }{
		"not JSON":                              {raw: secret},
		"not an object":                         {raw: `["` + secret + `"]`},
		"null":                                  {raw: `null`},
		"a value not a string":                  {raw: `{"X-A": 1}`},
		"an empty name":                         {raw: `{"": "` + secret + `"}`},
		"a name with a space":                   {raw: `{"Bearer ` + secret + `": "Authorization"}`},
		"an empty value":                        {raw: `{"X-A": ""}`},
		"a value with a newline":                {raw: `{"X-A": "` + secret + `\n"}`},
		"a reserved header":                     {raw: `{"content-type": "` + secret + `"}`},
		"the same header twice":                 {raw: `{"x-a": "` + secret + `", "X-A": "` + secret + `"}`},
		"the Dagster+ header with its variable": {raw: `{"dagster-cloud-api-token": "` + secret + `"}`, token: "t"},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			t.Setenv("DAGSTER_GRAPHQL_HEADERS", tt.raw)

			headers, err := loadGraphQLHeaders(tt.token)

			require.ErrorContains(t, err, "DAGSTER_GRAPHQL_HEADERS")
			assert.NotContains(t, err.Error(), secret)
			assert.Nil(t, headers)
		})
	}
}
