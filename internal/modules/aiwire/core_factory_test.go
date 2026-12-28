package aiwire

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/json"
	"encoding/pem"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/sukanemoero/booeluo-backend/internal/core/contentrating"
	"github.com/sukanemoero/booeluo-backend/internal/core/federation"
	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
	"github.com/sukanemoero/booeluo-backend/internal/core/secrets"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/aiendpoint"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/providers"
	"github.com/sukanemoero/booeluo-backend/internal/modules/execution"
	"github.com/sukanemoero/booeluo-backend/internal/runtime/worker"
)

func selfSignedCAAndLeaf(t *testing.T, cn string, ips []net.IP) (caPEM []byte, certPEM []byte, keyPEM []byte, tlsCert tls.Certificate) {
	t.Helper()
	caKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	caTmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "test-ca"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		IsCA:                  true,
		BasicConstraintsValid: true,
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageCRLSign,
	}
	caDER, err := x509.CreateCertificate(rand.Reader, caTmpl, caTmpl, &caKey.PublicKey, caKey)
	if err != nil {
		t.Fatal(err)
	}
	caCert, err := x509.ParseCertificate(caDER)
	if err != nil {
		t.Fatal(err)
	}
	caPEM = pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: caDER})

	leafKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	leafTmpl := &x509.Certificate{
		SerialNumber: big.NewInt(2),
		Subject:      pkix.Name{CommonName: cn},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		IPAddresses:  ips,
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth},
	}
	leafDER, err := x509.CreateCertificate(rand.Reader, leafTmpl, caCert, &leafKey.PublicKey, caKey)
	if err != nil {
		t.Fatal(err)
	}
	keyDER, err := x509.MarshalECPrivateKey(leafKey)
	if err != nil {
		t.Fatal(err)
	}
	certPEM = pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: leafDER})
	keyPEM = pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER})
	tlsCert, err = tls.X509KeyPair(certPEM, keyPEM)
	if err != nil {
		t.Fatal(err)
	}
	return caPEM, certPEM, keyPEM, tlsCert
}

type staticCredResolver struct {
	creds map[string]federation.SecretMaterial
}

func (r staticCredResolver) ResolvePinned(_ context.Context, ref string, ver int) (federation.SecretMaterial, error) {
	m, ok := r.creds[ref]
	if !ok || m.Version != ver {
		return federation.SecretMaterial{}, federation.ErrSecretVersionMissing
	}
	return m, nil
}

func TestCoreFactoryResolveMTLSAndParamPrecedenceAndFailClosed(t *testing.T) {
	caPEM, serverCertPEM, serverKeyPEM, _ := selfSignedCAAndLeaf(t, "127.0.0.1", []net.IP{net.ParseIP("127.0.0.1")})
	_, clientCertPEM, clientKeyPEM, _ := selfSignedCAAndLeaf(t, "backend-worker", nil)
	// Re-sign client cert with the same CA? Use a dedicated CA for mutual trust.
	_ = serverCertPEM
	_ = serverKeyPEM
	_ = clientCertPEM
	_ = clientKeyPEM

	// Build one CA signing both server and client.
	caKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	caTmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(10),
		Subject:               pkix.Name{CommonName: "booeluo-test-ca"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		IsCA:                  true,
		BasicConstraintsValid: true,
		KeyUsage:              x509.KeyUsageCertSign,
	}
	caDER, err := x509.CreateCertificate(rand.Reader, caTmpl, caTmpl, &caKey.PublicKey, caKey)
	if err != nil {
		t.Fatal(err)
	}
	caCert, _ := x509.ParseCertificate(caDER)
	caPEM = pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: caDER})
	caPool := x509.NewCertPool()
	caPool.AppendCertsFromPEM(caPEM)

	signLeaf := func(cn string, ips []net.IP) ([]byte, []byte, tls.Certificate) {
		k, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
		if err != nil {
			t.Fatal(err)
		}
		tmpl := &x509.Certificate{
			SerialNumber: big.NewInt(time.Now().UnixNano()),
			Subject:      pkix.Name{CommonName: cn},
			NotBefore:    time.Now().Add(-time.Hour),
			NotAfter:     time.Now().Add(time.Hour),
			IPAddresses:  ips,
			KeyUsage:     x509.KeyUsageDigitalSignature,
			ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth},
		}
		der, err := x509.CreateCertificate(rand.Reader, tmpl, caCert, &k.PublicKey, caKey)
		if err != nil {
			t.Fatal(err)
		}
		kder, _ := x509.MarshalECPrivateKey(k)
		cp := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
		kp := pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: kder})
		tc, err := tls.X509KeyPair(cp, kp)
		if err != nil {
			t.Fatal(err)
		}
		return cp, kp, tc
	}
	_, _, srvTLSCert := signLeaf("127.0.0.1", []net.IP{net.ParseIP("127.0.0.1")})
	cliCertPEM, cliKeyPEM, _ := signLeaf("booeluo-worker-mtls", nil)

	var seenCN atomic.Value
	var seenAuth atomic.Value
	var hits atomic.Int64
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		seenAuth.Store(r.Header.Get("Authorization"))
		if r.TLS != nil && len(r.TLS.PeerCertificates) > 0 {
			seenCN.Store(r.TLS.PeerCertificates[0].Subject.CommonName)
		}
		w.WriteHeader(http.StatusOK)
	}))
	srv.TLS = &tls.Config{
		Certificates: []tls.Certificate{srvTLSCert},
		ClientAuth:   tls.RequireAndVerifyClientCert,
		ClientCAs:    caPool,
		MinVersion:   tls.VersionTLS12,
	}
	srv.StartTLS()
	defer srv.Close()

	connID := int64(101)
	wrongConnID := int64(999)
	modelID := int64(201)
	temp := 0.25
	mot := 512
	store := &memSnapshotStore{
		snaps: map[string]federation.StoredSnapshot{
			"job-mtls": {
				JobID:          "job-mtls",
				CoreResourceID: 7,
				SubjectIssuer:  "https://auth.example.test/realms/booeluo",
				SubjectID:      "sub-1",
				Snapshot: federation.ExecutionSnapshot{
					EffectiveBindings: []federation.EffectiveBinding{
						{
							Role:            "vision",
							ModelRevisionID: modelID,
							Priority:        1,
							EffectiveParameters: federation.Parameters{
								Temperature:     &temp,
								MaxOutputTokens: &mot,
							},
						},
					},
					Revisions: []federation.RegistryRevision{
						{
							ID:         wrongConnID,
							ResourceID: 9,
							Kind:       "connection",
							Settings:   json.RawMessage(`{"protocol":"https-json","endpoint":"https://wrong.example.invalid","credential_ref":"security:conn_1_abc","credential_version":3}`),
						},
						{
							ID:                connID,
							ResourceID:        1,
							Kind:              "connection",
							CredentialVersion: 3,
							Settings: func() json.RawMessage {
								b, _ := json.Marshal(map[string]any{
									"protocol":           "https-json",
									"endpoint":           srv.URL,
									"credential_ref":     "security:conn_1_abc",
									"credential_version": 3,
									"provider":           "openai_compatible",
								})
								return b
							}(),
						},
						{
							ID:           modelID,
							ResourceID:   2,
							Kind:         "model",
							DependencyID: &connID,
							Settings:     json.RawMessage(`{"model_code":"synth-vision-v2","max_output_tokens":2048,"default_params":{"temperature":0.9},"pricing":{"input_per_1m_usd":1.5,"output_per_1m_usd":3.0,"provenance":"test"}}`),
						},
					},
				},
			},
		},
	}

	checker := &toggleChecker{}
	checker.allowed.Store(true)
	gate := execution.NewDispatchGate(store, checker, nil)
	credRes, err := execution.NewSnapshotCredentialResolver(store, staticCredResolver{
		creds: map[string]federation.SecretMaterial{
			"security:conn_1_abc": {
				Ref:           "security:conn_1_abc",
				Version:       3,
				Value:         secrets.New("synthetic-key-v3"),
				CustomCAPEM:   secrets.New(string(caPEM)),
				ClientCertPEM: secrets.New(string(cliCertPEM)),
				ClientKeyPEM:  secrets.New(string(cliKeyPEM)),
			},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	pol, err := aiendpoint.NewDynamic(aiendpoint.DynamicOptions{
		ApprovedPrivate: []aiendpoint.Rule{{
			BaseURL:    srv.URL,
			PrivateIPs: []netip.Addr{netip.MustParseAddr("127.0.0.1")},
		}},
	})
	if err != nil {
		t.Fatal(err)
	}
	pool := execution.NewCoreClientPool(gate, pol)
	defer pool.Close()

	// 1. Nil BuildCore in integrated mode must fail closed.
	nilStep := &CoreStep{Name: "vision", Binding: "vision", Integrated: true, Gate: gate, Resolver: credRes, Pool: pool}
	if _, err := nilStep.Handle(context.Background(), worker.Task{Job: jobs.Job{ID: "job-mtls"}}); err == nil {
		t.Fatal("expected nil BuildCore in integrated mode to fail closed")
	}

	// 2. Wrong role must NOT fall back to wrongConnID.
	wrongRoleStep := &CoreStep{
		Name: "vision", Binding: "nonexistent_role", Integrated: true, Gate: gate, Resolver: credRes, Pool: pool,
		BuildCore: func(context.Context, federation.StoredSnapshot, map[string]federation.SecretMaterial, *http.Client) (worker.Handler, error) {
			t.Fatal("BuildCore must not be called for missing binding role")
			return nil, nil
		},
	}
	if _, err := wrongRoleStep.Handle(context.Background(), worker.Task{Job: jobs.Job{ID: "job-mtls"}}); err == nil {
		t.Fatal("expected missing role to fail closed")
	}

	// 3. Valid binding resolves exact mTLS client cert, model, precedence params, and real adapter.
	var resolved *ResolvedBinding
	step := &CoreStep{
		Name: "vision", Binding: "vision", Integrated: true, Gate: gate, Resolver: credRes, Pool: pool,
		BuildCore: func(_ context.Context, snap federation.StoredSnapshot, creds map[string]federation.SecretMaterial, hc *http.Client) (worker.Handler, error) {
			var err error
			resolved, err = ResolveSnapshotBinding(snap, "vision", creds, hc, nil)
			if err != nil {
				return nil, err
			}
			if _, _, err := BuildCoreVisionAdapter(resolved); err != nil {
				return nil, err
			}
			return funcHandler{name: "vision", fn: func(ctx context.Context, _ worker.Task) (worker.Commit, error) {
				req, _ := http.NewRequestWithContext(ctx, http.MethodGet, srv.URL, nil)
				req.Header.Set("Authorization", "Bearer "+creds[resolved.CredentialRef].Value.Reveal())
				resp, err := hc.Do(req)
				if err != nil {
					return nil, err
				}
				resp.Body.Close()
				return nil, nil
			}}, nil
		},
	}
	if _, err := step.Handle(context.Background(), worker.Task{Job: jobs.Job{ID: "job-mtls"}}); err != nil {
		t.Fatalf("expected mTLS CoreStep to succeed, got %v", err)
	}
	if resolved == nil || resolved.ModelCode != "synth-vision-v2" {
		t.Fatalf("unexpected model code: %+v", resolved)
	}
	if resolved.MaxOutputTokens != 512 {
		t.Fatalf("expected effective max_output_tokens=512 (override over model 2048), got %d", resolved.MaxOutputTokens)
	}
	if got := resolved.EffectiveParameters["temperature"]; got != 0.25 {
		t.Fatalf("expected effective temperature=0.25 (override over model 0.9), got %v", got)
	}
	if cn, _ := seenCN.Load().(string); cn != "booeluo-worker-mtls" {
		t.Fatalf("expected upstream peer cert CN booeluo-worker-mtls, got %q", cn)
	}
	if auth, _ := seenAuth.Load().(string); !strings.Contains(auth, "synthetic-key-v3") {
		t.Fatalf("expected synthetic-key-v3 auth header, got %q", auth)
	}
	if hits.Load() != 1 {
		t.Fatalf("expected 1 hit, got %d", hits.Load())
	}
}

func TestCoreSnapshotAdapterRoutingAndParameters(t *testing.T) {
	connID := int64(1)
	modelID := int64(2)
	temp, topP, maxTokens := 0.2, 0.85, 512
	snap := federation.StoredSnapshot{
		CoreResourceID: 9,
		Snapshot: federation.ExecutionSnapshot{
			Revisions: []federation.RegistryRevision{
				{ID: connID, ResourceID: 1, Kind: "connection", Settings: json.RawMessage(`{"protocol":"https-json","endpoint":"https://openrouter.example.invalid/api/v1","provider":"openrouter","dialect":"openai_v1","capabilities":["vision","embeddings","rerank"],"routing":{"only":["venice/fp8","google-ai-studio","nvidia"],"data_collection":"deny","require_parameters":true},"zero_data_retention":true}`)},
				{ID: modelID, ResourceID: 2, Kind: "model", DependencyID: &connID, Settings: json.RawMessage(`{"model_code":"qwen/demo:free","capabilities":["vision"],"modalities":["text","image"],"routing":{"only":["venice/fp8"]},"max_output_tokens":65536,"context_window":500000,"content_rating_contract":"v2","default_params":{"temperature":0.9}}`)},
			},
			EffectiveBindings: []federation.EffectiveBinding{{Role: "vision", ModelRevisionID: modelID, EffectiveParameters: federation.Parameters{Temperature: &temp, TopP: &topP, MaxOutputTokens: &maxTokens}}},
		},
	}
	b, err := ResolveSnapshotBinding(snap, "vision", nil, &http.Client{}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if !b.Client.Connection().Supports(providers.CapVision) || b.Client.Connection().Supports(providers.CapEmbeddingText) {
		t.Fatal("model capability ceiling not enforced")
	}
	adapter, cfg, err := BuildCoreVisionAdapter(b)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Temperature != temp || cfg.TopP == nil || *cfg.TopP != topP || cfg.MaxTokens != maxTokens || cfg.ProviderMaxTokens != 65536 {
		t.Fatalf("effective generation parameters not wired: %+v", cfg)
	}
	route := adapter.Plan(256, 256)["provider"].(map[string]any)
	if route["allow_fallbacks"] != false || route["zdr"] != true || route["require_parameters"] != true || route["data_collection"] != "deny" {
		t.Fatalf("effective privacy routing not wired: %v", route)
	}
	if only := route["only"].([]string); len(only) != 1 || only[0] != "venice/fp8" {
		t.Fatalf("model route not pinned: %v", only)
	}
	if adapter.Params()["top_p"] != topP {
		t.Fatal("top_p missing from effective adapter parameters")
	}
	rating, _, err := BuildCoreContentRatingAdapter(b)
	if err != nil || rating.ContractVersion() != contentrating.ContractVersionV2 {
		t.Fatalf("content rating contract not applied: %v", err)
	}
	if _, _, err := BuildCoreRegionsAdapter(b); err != nil {
		t.Fatalf("regions adapter must have a valid detector id: %v", err)
	}
	if _, _, err := BuildCoreCompareAdapter(b); err != nil {
		t.Fatal(err)
	}
	for _, bad := range []string{
		`{"model_code":"demo","routing":{"only":["unapproved"]}}`,
		`{"model_code":"demo","routing":{"zdr":false}}`,
		`{"model_code":"demo","routing":{"require_parameters":false}}`,
		`{"model_code":"demo","routing":{"allow_fallbacks":true}}`,
	} {
		snap.Snapshot.Revisions[1].Settings = json.RawMessage(bad)
		if _, err := ResolveSnapshotBinding(snap, "vision", nil, &http.Client{}, nil); err == nil {
			t.Fatalf("accepted invalid routing: %s", bad)
		}
	}
	snap.Snapshot.Revisions[0].Settings = json.RawMessage(`{"endpoint":"https://local.example.invalid","provider":"ollama","dialect":"ollama_native"}`)
	snap.Snapshot.Revisions[1].Settings = json.RawMessage(`{"model_code":"qwen:8b"}`)
	native, err := ResolveSnapshotBinding(snap, "vision", nil, &http.Client{}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if native.Client.Connection().Dialect != providers.DialectOllamaNative {
		t.Fatal("native dialect was silently treated as OpenAI")
	}
}

func TestCoreCapabilityTranslationAndRerank(t *testing.T) {
	connID := int64(1)
	modelID := int64(2)
	snap := federation.StoredSnapshot{
		CoreResourceID: 1,
		Snapshot: federation.ExecutionSnapshot{
			Revisions: []federation.RegistryRevision{
				{ID: connID, ResourceID: 1, Kind: "connection", Settings: json.RawMessage(`{"endpoint":"https://openrouter.example.invalid/api/v1","provider":"openrouter","capabilities":["embeddings","rerank"]}`)},
				{ID: modelID, ResourceID: 2, Kind: "model", DependencyID: &connID, Settings: json.RawMessage(`{"model_code":"nvidia/demo:free","capabilities":["rerank"],"modalities":["text"],"routing":{"only":["nvidia"]}}`)},
			},
			EffectiveBindings: []federation.EffectiveBinding{{Role: "rerank", ModelRevisionID: modelID}},
		},
	}
	b, err := ResolveSnapshotBinding(snap, "rerank", nil, &http.Client{}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := BuildCoreRerankAdapter(b); err != nil {
		t.Fatal(err)
	}
	if b.Client.Connection().Supports(providers.CapVision) || !b.Client.Connection().Supports(providers.CapRerankText) {
		t.Fatal("incorrect rerank capability mapping")
	}
	snap.Snapshot.EffectiveBindings[0].Role = "embedding"
	snap.Snapshot.Revisions[1].Settings = json.RawMessage(`{"model_code":"google/demo","capabilities":["embeddings"],"modalities":["text","image"],"embedding_dimensions":1536,"routing":{"only":["google-ai-studio"]},"pricing":{"input_per_1m_usd":0.2,"image_per_1m_usd":0.45}}`)
	b, err = ResolveSnapshotBinding(snap, "embedding", nil, &http.Client{}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if !b.Client.Connection().Supports(providers.CapEmbeddingMixed) || b.Prices.ImagePerM != "0.45" {
		t.Fatal("multimodal embedding capability or price lost")
	}
	if _, _, err := BuildCoreEmbeddingAdapter(b, b.EmbeddingDimensions); err != nil {
		t.Fatal(err)
	}
	snap.Snapshot.Revisions[1].Settings = json.RawMessage(`{"model_code":"demo","capabilities":["embeddings"],"modalities":["text"],"embedding_dimensions":1536,"routing":{"only":["google-ai-studio"]}}`)
	b, err = ResolveSnapshotBinding(snap, "embedding", nil, &http.Client{}, nil)
	if err != nil || b.Client.Connection().Supports(providers.CapEmbeddingImage) {
		t.Fatalf("text-only embedding must not permit image dispatch: %v", err)
	}
}
