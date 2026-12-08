// Copyright FuseOne
// SPDX-License-Identifier: Apache-2.0

package artifactreceiver

import (
	"context"
	"crypto/sha256"
	"crypto/tls"
	"encoding/hex"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/fuseone-io/fusescope-collector-server/components/pkg/ingestpolicy"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
)

const (
	testOrg    = "7289423e-880c-43bb-a204-9e8520e9c6af"
	testKey    = "fs_ing_aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	wrongKey   = "fs_ing_bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
	publicKey  = "rum_pub_cccccccccccccccccccccccccccccccc"
	testDigest = "f473c2bef95f95b561e0c8bb2938a0ceda16089837016c8844d3f3798e6ecbaa"
)

func TestNativeUploadRelay(t *testing.T) {
	var requests atomic.Int32
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		assert.Equal(t, http.MethodPost, r.Method)
		assert.Equal(t, internalPath, r.URL.Path)
		assert.Equal(t, "Bearer collector.token", r.Header.Get("Authorization"))
		assert.Equal(t, testOrg, r.Header.Get(headerPrefix+"Organization"))
		assert.Equal(t, testKey, r.Header.Get(headerPrefix+"Key"))
		assert.Equal(t, "debuginfo", r.Header.Get(headerPrefix+"Kind"))
		assert.Equal(t, "cafe", r.Header.Get(headerPrefix+"Identity"))
		assert.Equal(t, "arm64", r.Header.Get(headerPrefix+"Architecture"))
		assert.Equal(t, "application/octet-stream", r.Header.Get("Content-Type"))
		assert.Empty(t, r.Header.Get("X-Other"))
		body, err := io.ReadAll(r.Body)
		if assert.NoError(t, err) {
			assert.Equal(t, "small owned fixture", string(body))
		}
		w.WriteHeader(http.StatusCreated)
		_, _ = io.WriteString(w, `{"id":"fixture","digest":"`+testDigest+`"}`)
	}))
	defer server.Close()

	handler := &relay{
		policy:     testPolicy(t),
		credential: func() (string, bool) { return "collector.token", true },
		client:     server.Client(),
		target:     server.URL + internalPath,
		maxBody:    maxNativeBytes,
		slots:      make(chan struct{}, 1),
	}
	request := func(key string) *http.Request {
		r := httptest.NewRequest(http.MethodPost, "https://collector"+UploadPath, strings.NewReader("small owned fixture"))
		r.Header.Set("Authorization", "Bearer "+key)
		r.Header.Set("Content-Type", "application/octet-stream")
		r.Header.Set(headerPrefix+"Kind", "debuginfo")
		r.Header.Set(headerPrefix+"Identity", "cafe")
		r.Header.Set(headerPrefix+"Architecture", "arm64")
		r.Header.Set("X-Other", "untrusted")
		return r
	}

	for _, tt := range []struct {
		name   string
		key    string
		change func(*http.Request)
		status int
	}{
		{name: "wrong signal", key: wrongKey, status: http.StatusForbidden},
		{name: "public RUM key", key: publicKey, status: http.StatusForbidden},
		{name: "unknown key", key: testKey + "d", status: http.StatusUnauthorized},
		{name: "another org", key: testKey, change: func(r *http.Request) {
			r.Header.Set(headerPrefix+"Organization", "35b5db1f-e03d-4302-8d0f-ff56f0a0ac2c")
		}, status: http.StatusForbidden},
		{name: "compressed", key: testKey, change: func(r *http.Request) {
			r.Header.Set("Content-Encoding", "gzip")
		}, status: http.StatusUnsupportedMediaType},
		{name: "oversize", key: testKey, change: func(r *http.Request) {
			r.ContentLength = maxNativeBytes + 1
		}, status: http.StatusRequestEntityTooLarge},
	} {
		t.Run(tt.name, func(t *testing.T) {
			r := request(tt.key)
			if tt.change != nil {
				tt.change(r)
			}
			response := httptest.NewRecorder()
			handler.ServeHTTP(response, r)
			assert.Equal(t, tt.status, response.Code)
			assert.Zero(t, requests.Load())
		})
	}

	r := request(testKey)
	r.ContentLength = -1
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, r)
	require.Equal(t, http.StatusCreated, response.Code, response.Body.String())
	assert.EqualValues(t, 1, requests.Load())
	assert.Contains(t, response.Body.String(), testDigest)

	handler.credential = func() (string, bool) { return "", false }
	response = httptest.NewRecorder()
	handler.ServeHTTP(response, request(testKey))
	assert.Equal(t, http.StatusServiceUnavailable, response.Code)
	assert.EqualValues(t, 1, requests.Load())
}

func TestArtifactClientDoesNotFollowRedirects(t *testing.T) {
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != internalPath {
			t.Error("artifact client followed redirect")
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		http.Redirect(w, r, "/unexpected", http.StatusFound)
	}))
	server.TLS = &tls.Config{MinVersion: tls.VersionTLS13}
	server.StartTLS()
	defer server.Close()

	trusted := server.Client().Transport.(*http.Transport).TLSClientConfig.Clone()
	trusted.MinVersion = tls.VersionTLS13
	client := artifactClient(trusted)
	defer client.CloseIdleConnections()
	request, err := http.NewRequestWithContext(context.Background(), http.MethodPost, server.URL+internalPath, strings.NewReader("fixture"))
	require.NoError(t, err)
	request.Header.Set("Authorization", "Bearer collector.token")
	request.Header.Set(headerPrefix+"Key", testKey)
	response, err := client.Do(request)
	require.NoError(t, err)
	defer response.Body.Close()
	assert.Equal(t, http.StatusFound, response.StatusCode)
}

func testPolicy(t *testing.T) *ingestpolicy.Store {
	t.Helper()
	now := time.Now().UTC()
	policy := ingestpolicy.Policy{
		SchemaVersion: 1, Version: 1, IssuedAt: now.Format(time.RFC3339),
		Keys: []ingestpolicy.Key{
			{ID: "e8b39bcd-de2e-474a-a66e-a805f6bbacb2", SHA256: keyDigest(testKey), OrgID: testOrg, Kind: ingestpolicy.KindSecret, Signals: []string{"artifacts"}},
			{ID: "e6ace801-cedc-4d71-835e-5804c98ca634", SHA256: keyDigest(wrongKey), OrgID: testOrg, Kind: ingestpolicy.KindSecret, Signals: []string{"logs"}},
			{ID: "a01bdedb-f99f-4f7a-b49a-13143d224c02", SHA256: keyDigest(publicKey), OrgID: testOrg, Kind: ingestpolicy.KindPublic, Signals: []string{"traces"}, ApplicationID: pointer("90257540-2c28-47f4-bd1d-5945eefcfa14")},
		},
		RUMApplications: []ingestpolicy.RUMApplication{
			{ID: "90257540-2c28-47f4-bd1d-5945eefcfa14", OrgID: testOrg, Name: "web", Environment: "test", Platform: ingestpolicy.PlatformWeb, AllowedOrigins: []string{}, AllowedPackageNames: []string{}, PIIPolicy: ingestpolicy.PIIPolicy{QueryAllowlist: []string{}, URLAllowlist: []string{}}},
		},
	}
	encoded, err := json.Marshal(&policy)
	require.NoError(t, err)
	store := ingestpolicy.NewStore(zap.NewNop(), nil)
	require.NoError(t, store.Apply(encoded, now))
	return store
}

func keyDigest(raw string) string {
	hash := sha256.Sum256([]byte(raw))
	return hex.EncodeToString(hash[:])
}

func pointer(value string) *string { return &value }
