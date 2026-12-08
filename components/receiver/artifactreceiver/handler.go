// Copyright FuseOne
// SPDX-License-Identifier: Apache-2.0

package artifactreceiver

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"mime"
	"net/http"
	"strings"
	"time"

	"github.com/fuseone-io/fusescope-collector-server/components/pkg/ingestpolicy"
)

const (
	// UploadPath accepts a single ELF debug file or Mach-O DWARF member.
	UploadPath     = "/artifacts/v1/native"
	internalPath   = "/internal/v1/artifacts/native"
	headerPrefix   = "FuseScope-Artifact-"
	maxReceiptSize = 4096
)

type relay struct {
	policy     ingestpolicy.Source
	credential func() (string, bool)
	client     *http.Client
	target     string
	maxBody    int64
	slots      chan struct{}
}

func (handler *relay) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.TLS == nil {
		http.Error(w, "TLS required", http.StatusForbidden)
		return
	}
	policy := handler.policy.Current()
	if policy == nil {
		retry(w, "ingest policy unavailable")
		return
	}
	secret := uploadKey(r.Header)
	if secret == "" {
		http.Error(w, "ingestion key required", http.StatusUnauthorized)
		return
	}
	key := policy.Key(sha256.Sum256([]byte(secret)))
	if key == nil || !key.UsableAt(time.Now()) {
		http.Error(w, "ingestion key unauthorized", http.StatusUnauthorized)
		return
	}
	if key.Kind != ingestpolicy.KindSecret || key.Signals&ingestpolicy.SignalArtifacts == 0 {
		http.Error(w, "artifacts signal required", http.StatusForbidden)
		return
	}
	claimed := r.Header.Values(headerPrefix + "Organization")
	if len(claimed) > 1 || len(claimed) == 1 && claimed[0] != key.OrgID {
		http.Error(w, "artifact key belongs to another organization", http.StatusForbidden)
		return
	}
	mediaType, _, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
	if err != nil || mediaType != "application/octet-stream" || r.Header.Get("Content-Encoding") != "" {
		http.Error(w, "native artifact body must be application/octet-stream", http.StatusUnsupportedMediaType)
		return
	}
	if r.ContentLength > handler.maxBody {
		http.Error(w, "native artifact exceeds upload limit", http.StatusRequestEntityTooLarge)
		return
	}
	credential, ready := handler.credential()
	if !ready {
		retry(w, "collector credential unavailable")
		return
	}
	select {
	case handler.slots <- struct{}{}:
		defer func() { <-handler.slots }()
	default:
		retry(w, "artifact receiver busy")
		return
	}
	handler.forward(w, r, key.OrgID, secret, credential)
}

func (handler *relay) forward(w http.ResponseWriter, r *http.Request, org, secret, credential string) {
	body := http.MaxBytesReader(w, r.Body, handler.maxBody)
	request, err := http.NewRequestWithContext(r.Context(), http.MethodPost, handler.target, body)
	if err != nil {
		retry(w, "artifact backend unavailable")
		return
	}
	request.ContentLength = r.ContentLength
	request.Header.Set("Authorization", "Bearer "+credential)
	request.Header.Set("Content-Type", "application/octet-stream")
	request.Header.Set(headerPrefix+"Organization", org)
	request.Header.Set(headerPrefix+"Key", secret)
	for _, suffix := range []string{"Kind", "Identity", "Architecture", "Application", "Release", "Service"} {
		name := headerPrefix + suffix
		for _, value := range r.Header.Values(name) {
			request.Header.Add(name, value)
		}
	}

	response, err := handler.client.Do(request)
	if err != nil {
		var tooLarge *http.MaxBytesError
		if errors.As(err, &tooLarge) {
			http.Error(w, "native artifact exceeds upload limit", http.StatusRequestEntityTooLarge)
		} else {
			retry(w, "artifact backend unavailable")
		}
		return
	}
	defer response.Body.Close()
	switch response.StatusCode {
	case http.StatusCreated:
		relayReceipt(w, response.Body)
	case http.StatusBadRequest, http.StatusForbidden, http.StatusRequestTimeout, http.StatusConflict,
		http.StatusRequestEntityTooLarge, http.StatusUnsupportedMediaType, http.StatusUnprocessableEntity:
		http.Error(w, "native artifact rejected by backend", response.StatusCode)
	default:
		retry(w, "artifact backend unavailable")
	}
}

func relayReceipt(w http.ResponseWriter, body io.Reader) {
	payload, err := io.ReadAll(io.LimitReader(body, maxReceiptSize+1))
	var receipt struct {
		ID     string `json:"id"`
		Digest string `json:"digest"`
	}
	if err != nil || len(payload) > maxReceiptSize || json.Unmarshal(payload, &receipt) != nil ||
		receipt.ID == "" || len(receipt.Digest) != sha256.Size*2 {
		retry(w, "invalid artifact receipt from backend")
		return
	}
	if _, err := hex.DecodeString(receipt.Digest); err != nil {
		retry(w, "invalid artifact receipt from backend")
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusCreated)
	_ = json.NewEncoder(w).Encode(receipt)
}

func retry(w http.ResponseWriter, message string) {
	w.Header().Set("Retry-After", "1")
	http.Error(w, message, http.StatusServiceUnavailable)
}

func uploadKey(headers http.Header) string {
	auth := headers.Values("Authorization")
	legacy := headers.Values("signoz-ingestion-key")
	sigNoz := headers.Values("SigNoz-Api-Key")
	if len(auth)+len(legacy)+len(sigNoz) != 1 {
		return ""
	}
	var raw string
	switch {
	case len(auth) == 1:
		scheme, secret, ok := strings.Cut(auth[0], " ")
		if !ok || !strings.EqualFold(scheme, "Bearer") {
			return ""
		}
		raw = secret
	case len(legacy) == 1:
		raw = legacy[0]
	default:
		raw = sigNoz[0]
	}
	if len(raw) > 256 || strings.ContainsAny(raw, " \t\r\n") {
		return ""
	}
	return raw
}
