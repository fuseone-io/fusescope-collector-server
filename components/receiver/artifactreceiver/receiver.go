// Copyright FuseOne
// SPDX-License-Identifier: Apache-2.0

// Package artifactreceiver relays native symbol uploads from CI to FuseScope.
package artifactreceiver // import "github.com/fuseone-io/fusescope-collector-server/components/receiver/artifactreceiver"

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"net/url"
	"time"

	"github.com/fuseone-io/fusescope-collector-server/components/pkg/ingestpolicy"
	"github.com/fuseone-io/fusescope-collector-server/components/receiver/artifactreceiver/internal/metadata"
	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/component/componentstatus"
	"go.opentelemetry.io/collector/config/configtls"
	"go.opentelemetry.io/collector/consumer"
	"go.opentelemetry.io/collector/receiver"
	"golang.org/x/net/netutil"
)

const (
	maxNativeBytes = 16 << 20
	maxConnections = 128
)

type Config struct {
	Endpoint    string                 `mapstructure:"endpoint"`
	TLS         configtls.ServerConfig `mapstructure:"tls"`
	BackendURL  string                 `mapstructure:"backend_url"`
	BackendTLS  configtls.ClientConfig `mapstructure:"backend_tls"`
	Policy      component.ID           `mapstructure:"ingest_policy"`
	MaxBodySize int64                  `mapstructure:"max_body_size"`
}

func createDefaultConfig() component.Config {
	return &Config{Policy: component.MustNewID("fusescope_opamp"), MaxBodySize: maxNativeBytes}
}

func (cfg *Config) Validate() error {
	if _, port, err := net.SplitHostPort(cfg.Endpoint); err != nil || port == "" {
		return errors.New("artifact receiver endpoint must be a TCP host:port")
	}
	if cfg.TLS.CertFile == "" || cfg.TLS.KeyFile == "" {
		return errors.New("artifact receiver requires TLS certificate and key files")
	}
	if cfg.TLS.MinVersion != "" && cfg.TLS.MinVersion != "1.3" ||
		cfg.BackendTLS.MinVersion != "" && cfg.BackendTLS.MinVersion != "1.3" ||
		cfg.BackendTLS.Insecure || cfg.BackendTLS.InsecureSkipVerify {
		return errors.New("artifact receiver connections require TLS 1.3 with certificate verification")
	}
	if cfg.BackendTLS.CertPem != "" || cfg.BackendTLS.KeyPem != "" {
		return errors.New("artifact receiver backend client credentials must come from files")
	}
	if cfg.MaxBodySize <= 0 || cfg.MaxBodySize > maxNativeBytes || cfg.Policy == (component.ID{}) {
		return errors.New("artifact receiver needs an ingest policy and a positive max_body_size of at most 16 MiB")
	}
	_, err := backendTarget(cfg.BackendURL)
	return err
}

func backendTarget(raw string) (string, error) {
	u, err := url.Parse(raw)
	if err != nil || u.Scheme != "https" || u.Hostname() == "" || u.User != nil ||
		u.RawQuery != "" || u.ForceQuery || u.Fragment != "" || (u.EscapedPath() != "" && u.EscapedPath() != "/") {
		return "", errors.New("artifact receiver backend_url must be a trusted HTTPS origin")
	}
	return u.JoinPath(internalPath).String(), nil
}

// NewFactory supplies the HTTP receiver lifecycle through a logs pipeline.
// Uploaded objects take the intake path directly.
func NewFactory() receiver.Factory {
	return receiver.NewFactory(metadata.Type, createDefaultConfig,
		receiver.WithLogs(func(_ context.Context, _ receiver.Settings, config component.Config, _ consumer.Logs) (receiver.Logs, error) {
			return &artifactReceiver{config: config.(*Config)}, nil
		}, metadata.LogsStability))
}

type artifactProvider interface {
	ingestpolicy.Provider
	ArtifactCredential() (string, bool)
}

type artifactReceiver struct {
	config *Config
	server *http.Server
	client *http.Client
}

func (r *artifactReceiver) Start(ctx context.Context, host component.Host) error {
	if err := r.config.Validate(); err != nil {
		return err
	}
	provider, ok := host.GetExtensions()[r.config.Policy].(artifactProvider)
	if !ok {
		return errors.New("artifact receiver requires the OpAMP extension's policy and collector credential")
	}
	policy := provider.IngestPolicy()
	if policy == nil {
		return errors.New("artifact receiver has no ingest policy source")
	}
	target, err := backendTarget(r.config.BackendURL)
	if err != nil {
		return err
	}
	listenerTLS, clientTLS := r.config.TLS, r.config.BackendTLS
	listenerTLS.MinVersion, clientTLS.MinVersion = "1.3", "1.3"
	tlsServer, err := listenerTLS.LoadTLSConfig(ctx)
	if err != nil {
		return fmt.Errorf("load artifact receiver TLS: %w", err)
	}
	tlsClient, err := clientTLS.LoadTLSConfig(ctx)
	if err != nil {
		return fmt.Errorf("load artifact backend TLS: %w", err)
	}
	listener, err := net.Listen("tcp", r.config.Endpoint)
	if err != nil {
		return err
	}
	r.client = artifactClient(tlsClient)
	handler := &relay{
		policy: policy, credential: provider.ArtifactCredential, client: r.client,
		target: target, maxBody: r.config.MaxBodySize, slots: make(chan struct{}, 1),
	}
	mux := http.NewServeMux()
	mux.Handle("POST "+UploadPath, handler)
	r.server = &http.Server{
		Handler: mux, TLSConfig: tlsServer, ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout: 35 * time.Second, WriteTimeout: 60 * time.Second, IdleTimeout: 30 * time.Second,
		MaxHeaderBytes: 8 << 10, ErrorLog: log.New(io.Discard, "", 0),
	}
	go func() {
		if err := r.server.ServeTLS(netutil.LimitListener(listener, maxConnections), "", ""); err != nil && !errors.Is(err, http.ErrServerClosed) {
			componentstatus.ReportStatus(host, componentstatus.NewFatalErrorEvent(err))
		}
	}()
	return nil
}

func (r *artifactReceiver) Shutdown(ctx context.Context) error {
	if r.server == nil {
		return nil
	}
	defer r.client.CloseIdleConnections()
	if err := r.server.Shutdown(ctx); err != nil {
		return errors.Join(err, r.server.Close())
	}
	return nil
}

func artifactClient(cfg *tls.Config) *http.Client {
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.Proxy = nil
	transport.TLSClientConfig = cfg
	transport.DisableCompression = true
	return &http.Client{
		Transport: transport,
		Timeout:   50 * time.Second,
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
}
