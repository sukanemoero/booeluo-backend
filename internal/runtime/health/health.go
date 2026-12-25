// Package health serves role liveness and readiness on a loopback-only HTTP
// listener and provides the client side used by the `-healthcheck` flag of
// the role binaries. The checks themselves are internal/core/health
// checkers aggregated per role by the composition roots.
//
// The role images are `scratch` images without a shell or HTTP client, so a
// container health check runs the role binary itself (`/app -healthcheck`),
// which probes the role's own readiness endpoint over the container's
// loopback interface. The api role serves /health/ready on its main
// listener; the coordinator, outbox and worker roles have no HTTP API and
// serve only these two endpoints on health.listen_address, which must be a
// loopback address so nothing is exposed beyond the container (or host)
// network namespace:
//
//	GET /health/live   200 while the role's main loop makes progress;
//	                   never depends on PostgreSQL or NATS
//	GET /health/ready  200 when no required check fails, otherwise 503
//
// Bodies are {"status":"live"|"not_live"|"ready"|"not_ready",
// "failing":["<check>",...], "degraded":["<check>",...]} with fixed check
// names only: no error text,
// versions, hosts or latencies (those are logged on state transitions).
package health

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"strconv"
	"time"

	corehealth "github.com/sukanemoero/booeluo-backend/internal/core/health"
)

// Body is the JSON document of /health/live and /health/ready.
type Body struct {
	Status   string   `json:"status"`
	Failing  []string `json:"failing,omitempty"`
	Degraded []string `json:"degraded,omitempty"`
}

// ReadyBody maps a readiness report to the response status code and body.
// failing lists every failing check, also optional ones that do not make
// the role not ready. Degraded lists dependency warnings separately; neither
// list exposes adapter errors or credentials.
func ReadyBody(r corehealth.Report) (int, Body) {
	b := Body{Status: "ready", Failing: r.Failing()}
	for _, c := range r.Checks {
		if c.Result.Status == corehealth.StatusDegraded {
			b.Degraded = append(b.Degraded, c.Name)
		}
	}
	if r.Ready() {
		return http.StatusOK, b
	}
	b.Status = "not_ready"
	return http.StatusServiceUnavailable, b
}

// Options configures a Server.
type Options struct {
	// Address is the loopback host:port to listen on.
	Address string
	// Live decides /health/live (main-loop progress only; configure it
	// without caching).
	Live *corehealth.Aggregator
	// Ready decides /health/ready (normally the Live checkers plus the
	// role's dependencies, cached briefly).
	Ready *corehealth.Aggregator
}

// Server is a bound health listener.
type Server struct {
	opts Options
	ln   net.Listener
	srv  *http.Server
}

// ValidateLoopbackAddress checks that addr is host:port with a loopback IP
// literal (127.0.0.0/8, ::1) or "localhost" and a port between 1 and 65535.
func ValidateLoopbackAddress(addr string) error {
	host, port, err := net.SplitHostPort(addr)
	if err != nil {
		return fmt.Errorf("health: address %q must be host:port", addr)
	}
	if p, err := strconv.Atoi(port); err != nil || p < 1 || p > 65535 {
		return fmt.Errorf("health: address %q must have a port between 1 and 65535", addr)
	}
	if host == "localhost" {
		return nil
	}
	ip := net.ParseIP(host)
	if ip == nil || !ip.IsLoopback() {
		return fmt.Errorf("health: address %q must use a loopback host (127.0.0.1, ::1 or localhost)", addr)
	}
	return nil
}

// Listen validates the options and binds the listener, so a port conflict
// fails role startup instead of surfacing later.
func Listen(opts Options) (*Server, error) {
	if err := ValidateLoopbackAddress(opts.Address); err != nil {
		return nil, err
	}
	if opts.Live == nil || opts.Ready == nil {
		return nil, errors.New("health: live and ready aggregators are required")
	}
	ln, err := net.Listen("tcp", opts.Address)
	if err != nil {
		return nil, fmt.Errorf("health: listen: %w", err)
	}
	s := &Server{opts: opts, ln: ln}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /health/live", s.live)
	mux.HandleFunc("GET /health/ready", s.ready)
	s.srv = &http.Server{
		Handler:           mux,
		ReadHeaderTimeout: 2 * time.Second,
		ReadTimeout:       5 * time.Second,
		// Evaluations are serialized by the aggregators: allow a queue.
		WriteTimeout:   30 * time.Second,
		IdleTimeout:    30 * time.Second,
		MaxHeaderBytes: 4 << 10,
	}
	return s, nil
}

// Addr returns the bound address.
func (s *Server) Addr() string { return s.ln.Addr().String() }

// Run serves until ctx is canceled, then closes the listener. It is a
// lifecycle task.
func (s *Server) Run(ctx context.Context) error {
	errc := make(chan error, 1)
	go func() { errc <- s.srv.Serve(s.ln) }()
	select {
	case err := <-errc:
		return fmt.Errorf("health: serve: %w", err)
	case <-ctx.Done():
	}
	sctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), time.Second)
	defer cancel()
	if err := s.srv.Shutdown(sctx); err != nil {
		_ = s.srv.Close()
	}
	if err := <-errc; err != nil && !errors.Is(err, http.ErrServerClosed) {
		return fmt.Errorf("health: serve: %w", err)
	}
	return nil
}

// Close releases the listener (also of a server that never ran) and
// closes open connections. It is safe after Run returned.
func (s *Server) Close() error {
	_ = s.ln.Close()
	return s.srv.Close()
}

func write(w http.ResponseWriter, code int, b Body) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(b)
}

func (s *Server) live(w http.ResponseWriter, r *http.Request) {
	rep := s.opts.Live.Report(r.Context())
	if rep.Ready() {
		write(w, http.StatusOK, Body{Status: "live"})
		return
	}
	write(w, http.StatusServiceUnavailable, Body{Status: "not_live", Failing: rep.Failing()})
}

func (s *Server) ready(w http.ResponseWriter, r *http.Request) {
	code, b := ReadyBody(s.opts.Ready.Report(r.Context()))
	write(w, code, b)
}

// ReadyURL returns the readiness URL of a listener bound to listenAddr. An
// unspecified host (empty, 0.0.0.0, ::) is probed on the IPv4 or IPv6
// loopback address.
func ReadyURL(listenAddr string, https bool) (string, error) {
	host, port, err := net.SplitHostPort(listenAddr)
	if err != nil {
		return "", fmt.Errorf("health: address %q must be host:port", listenAddr)
	}
	switch host {
	case "", "0.0.0.0":
		host = "127.0.0.1"
	case "::":
		host = "::1"
	}
	scheme := "http"
	if https {
		scheme = "https"
	}
	return scheme + "://" + net.JoinHostPort(host, port) + "/health/ready", nil
}

// Probe performs one readiness request and returns nil for HTTP 200. With
// https the server certificate is not verified: the probe targets the
// process's own listener on loopback, sends no credentials and reads no
// data beyond the status.
func Probe(ctx context.Context, url string, https bool) error {
	return probe(ctx, url, https, false, nil)
}

// probe keeps the container readiness contract unchanged. A feature check
// additionally requires the readiness report to have no degraded or failing
// checks, including optional checks. No image, key or provider is contacted.
func probe(ctx context.Context, url string, https, full bool, clientCert *tls.Certificate) error {
	tr := &http.Transport{Proxy: nil, DisableKeepAlives: true}
	if https {
		tr.TLSClientConfig = &tls.Config{MinVersion: tls.VersionTLS12, InsecureSkipVerify: true} //nolint:gosec // loopback self-probe, see doc
		if clientCert != nil {
			tr.TLSClientConfig.Certificates = []tls.Certificate{*clientCert}
		}
	}
	defer tr.CloseIdleConnections()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return err
	}
	resp, err := (&http.Client{Transport: tr}).Do(req)
	if err != nil {
		return fmt.Errorf("health: probe: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		return fmt.Errorf("health: %s returned %d: %s", url, resp.StatusCode, body)
	}
	if !full {
		return nil
	}
	const maxBody = 4096
	raw, err := io.ReadAll(io.LimitReader(resp.Body, maxBody+1))
	var b Body
	if err != nil || len(raw) > maxBody || json.Unmarshal(raw, &b) != nil || b.Status != "ready" {
		return errors.New("health: invalid feature readiness response")
	}
	if len(b.Failing) != 0 || len(b.Degraded) != 0 {
		return fmt.Errorf("health: feature unavailable or degraded (failing=%v, degraded=%v)", b.Failing, b.Degraded)
	}
	return nil
}

// CheckCommand implements the `-healthcheck` flag: it probes the readiness
// endpoint of a listener bound to listenAddr (bounded by timeout), writes a
// one-line reason to w on failure and returns the process exit status (0
// ready, 1 not ready).
func CheckCommand(w io.Writer, listenAddr string, https bool, timeout time.Duration) int {
	return checkCommand(w, listenAddr, https, timeout, false, nil)
}

// CheckMTLSCommand is CheckCommand for an HTTPS listener that requires a
// client certificate: the probe presents the pair read from certFile and
// keyFile. The listener verifies it like any other client.
func CheckMTLSCommand(w io.Writer, listenAddr, certFile, keyFile string, timeout time.Duration) int {
	cert, err := tls.LoadX509KeyPair(certFile, keyFile)
	if err != nil {
		fmt.Fprintln(w, "healthcheck: client certificate:", err)
		return 1
	}
	return checkCommand(w, listenAddr, true, timeout, false, &cert)
}

// CheckFeatureCommand is an explicit diagnostic, not a container health
// check. Optional dependencies must pass too; a degraded worker stays alive.
func CheckFeatureCommand(w io.Writer, listenAddr string, https bool, timeout time.Duration) int {
	return checkCommand(w, listenAddr, https, timeout, true, nil)
}

func checkCommand(w io.Writer, listenAddr string, https bool, timeout time.Duration, full bool, clientCert *tls.Certificate) int {
	if listenAddr == "" {
		fmt.Fprintln(w, "healthcheck: no readiness listener configured (set health.listen_address or BOOELUO_HEALTH_LISTEN_ADDRESS)")
		return 1
	}
	url, err := ReadyURL(listenAddr, https)
	if err != nil {
		fmt.Fprintln(w, "healthcheck:", err)
		return 1
	}
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	if err := probe(ctx, url, https, full, clientCert); err != nil {
		fmt.Fprintln(w, "healthcheck:", err)
		return 1
	}
	return 0
}

// RoleAggregators builds the aggregators of a role: liveness runs the live
// checkers uncached; readiness runs the live checkers (required) plus the
// ready registrations, cached for corehealth.DefaultCacheTTL. Check
// transitions are logged to log. The readiness aggregator also feeds the
// role's heartbeat (internal/runtime/heartbeat), with or without a
// listener.
func RoleAggregators(log *slog.Logger, live []corehealth.Checker, ready []corehealth.Registration) (la, ra *corehealth.Aggregator, err error) {
	var liveRegs []corehealth.Registration
	for _, c := range live {
		liveRegs = append(liveRegs, corehealth.Registration{Checker: c, Required: true})
	}
	la, err = corehealth.NewAggregator(corehealth.AggregatorOptions{Kind: "liveness", CacheTTL: -1, Logger: log}, liveRegs...)
	if err != nil {
		return nil, nil, err
	}
	ra, err = corehealth.NewAggregator(corehealth.AggregatorOptions{Kind: "readiness", Logger: log},
		append(append([]corehealth.Registration{}, liveRegs...), ready...)...)
	if err != nil {
		return nil, nil, err
	}
	return la, ra, nil
}

// ListenRole builds the aggregators of a role (RoleAggregators) and binds
// its listener at addr.
func ListenRole(addr string, log *slog.Logger, live []corehealth.Checker, ready []corehealth.Registration) (*Server, error) {
	la, ra, err := RoleAggregators(log, live, ready)
	if err != nil {
		return nil, err
	}
	return Listen(Options{Address: addr, Live: la, Ready: ra})
}
