// Copyright FuseOne
// SPDX-License-Identifier: Apache-2.0

package ingest

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
)

func TestArtifactCredentialIsEphemeral(t *testing.T) {
	ingress := New(zap.NewNop(), t.TempDir())
	now := time.Now()
	ingress.now = func() time.Time { return now }
	credential := map[string]any{"token": "signed.collector.credential", "expiresAt": now.Add(time.Minute)}
	data, err := json.Marshal(credential)
	require.NoError(t, err)

	_, ready := ingress.ArtifactCredential()
	assert.False(t, ready)
	ingress.OnCustomMessage(message("artifactCredential", data))
	token, ready := ingress.ArtifactCredential()
	require.True(t, ready)
	assert.Equal(t, "signed.collector.credential", token)

	ingress.OnCustomMessage(message("artifactCredential", []byte(`{"token":"untrusted\r\n","expiresAt":"2099-01-01T00:00:00Z"}`)))
	token, ready = ingress.ArtifactCredential()
	require.True(t, ready)
	assert.Equal(t, "signed.collector.credential", token)
	now = now.Add(time.Minute)
	_, ready = ingress.ArtifactCredential()
	assert.False(t, ready)
	_, ready = New(zap.NewNop(), ingress.dir).ArtifactCredential()
	assert.False(t, ready)
}
