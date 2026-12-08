// Copyright FuseOne
// SPDX-License-Identifier: Apache-2.0

package ingest

import (
	"encoding/json"
	"strings"
	"time"
)

const artifactCredentialType = "artifactCredential"

type artifactCredential struct {
	Token     string    `json:"token"`
	ExpiresAt time.Time `json:"expiresAt"`
}

func (i *Ingest) acceptArtifactCredential(data []byte) {
	if len(data) > 4096 {
		return
	}
	var credential artifactCredential
	if err := json.Unmarshal(data, &credential); err != nil {
		return
	}
	if len(credential.Token) == 0 || len(credential.Token) > 2048 ||
		strings.IndexFunc(credential.Token, invalidBearerCharacter) >= 0 ||
		!credential.ExpiresAt.After(i.now()) {
		return
	}
	i.artifact.Store(&credential)
}

func invalidBearerCharacter(char rune) bool {
	return !(char >= 'A' && char <= 'Z' || char >= 'a' && char <= 'z' ||
		char >= '0' && char <= '9' || char == '-' || char == '_' || char == '.')
}

// ArtifactCredential is kept only in memory. A collector can use it until
// it expires, even while its OpAMP connection is being re-established.
func (i *Ingest) ArtifactCredential() (string, bool) {
	credential := i.artifact.Load()
	if credential == nil || !credential.ExpiresAt.After(i.now()) {
		return "", false
	}
	return credential.Token, true
}
