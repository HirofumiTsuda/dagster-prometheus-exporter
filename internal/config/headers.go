package config

import (
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"strings"
)

// reservedHeaders are the ones that the exporter or net/http sets itself.
var reservedHeaders = map[string]bool{
	"Connection":        true,
	"Content-Length":    true,
	"Content-Type":      true,
	"Host":              true,
	"Transfer-Encoding": true,
}

// loadGraphQLHeaders reads DAGSTER_GRAPHQL_HEADERS, a JSON object from header
// name to value that is sent on every GraphQL request, for a Dagster behind an
// authenticating proxy. It returns nil when the variable is unset.
//
// The values are credentials, so no error message repeats any part of the
// variable's value, not even the JSON decoder's own, which quotes it.
func loadGraphQLHeaders(dagsterCloudAPIToken string) (http.Header, error) {
	raw := os.Getenv("DAGSTER_GRAPHQL_HEADERS")
	if raw == "" {
		return nil, nil //nolint:nilnil // unset means "send no extra headers", not an error
	}
	var values map[string]string
	if err := json.Unmarshal([]byte(raw), &values); err != nil || values == nil {
		return nil, fmt.Errorf("invalid DAGSTER_GRAPHQL_HEADERS value: it must be a JSON object from header names to string values")
	}

	headers := make(http.Header, len(values))
	for name, value := range values {
		// A name is checked before it is ever printed: a swapped name and
		// value would otherwise put the credential in the log.
		if !isHeaderName(name) {
			return nil, fmt.Errorf("invalid DAGSTER_GRAPHQL_HEADERS value: a header name is empty or has a character that a header name cannot have")
		}
		key := http.CanonicalHeaderKey(name)
		switch {
		case reservedHeaders[key]:
			return nil, fmt.Errorf("invalid DAGSTER_GRAPHQL_HEADERS value: the %s header cannot be set", key)
		case headers.Get(key) != "":
			return nil, fmt.Errorf("invalid DAGSTER_GRAPHQL_HEADERS value: the %s header is given twice", key)
		case dagsterCloudAPIToken != "" && key == http.CanonicalHeaderKey("Dagster-Cloud-Api-Token"):
			return nil, fmt.Errorf("invalid DAGSTER_GRAPHQL_HEADERS value: the %s header is already set by DAGSTER_CLOUD_API_TOKEN", key)
		case !isHeaderValue(value):
			return nil, fmt.Errorf("invalid DAGSTER_GRAPHQL_HEADERS value: the value of the %s header is empty or has a control character", key)
		}
		headers.Set(key, value)
	}
	return headers, nil
}

// isHeaderName reports whether name is a token of RFC 9110.
func isHeaderName(name string) bool {
	const symbols = "!#$%&'*+-.^_`|~"
	for _, r := range name {
		isAlnum := r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' || r >= '0' && r <= '9'
		if !isAlnum && !strings.ContainsRune(symbols, r) {
			return false
		}
	}
	return name != ""
}

// isHeaderValue reports whether value can be sent. A newline, which a value
// read from a file easily ends with, would fail every request instead.
func isHeaderValue(value string) bool {
	for _, r := range value {
		if r < ' ' && r != '\t' || r == 0x7f {
			return false
		}
	}
	return value != ""
}
