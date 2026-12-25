package collector

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestSetHeadersSendsThemOnEveryRequest(t *testing.T) {
	var got http.Header
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		got = r.Header
		_, _ = w.Write([]byte(`{"data": {"version": "1.0.0"}}`))
	}))
	defer ts.Close()
	SetHeaders(http.Header{"Authorization": {"Bearer abc"}})
	t.Cleanup(func() { SetHeaders(nil) })

	_, err := GetVersion(t.Context(), GetVersionRequest(), ts.URL, "")

	require.NoError(t, err)
	assert.Equal(t, "Bearer abc", got.Get("Authorization"))
	assert.Equal(t, "application/json", got.Get("Content-Type"))
}
