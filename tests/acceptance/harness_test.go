package acceptance

// Process-level harness for the fault-injection tests (faults_test.go).
//
// Inputs (set by tests/acceptance/faults.sh):
//
//	BOOELUO_TEST_ACCEPTANCE=1          gate
//	BOOELUO_ACC_PG_ADMIN_DSN           superuser DSN of a disposable PostgreSQL
//	                                   (each scenario creates and drops its own database)
//	BOOELUO_ACC_NATS_URL, _USER, _PASSWORD
//	                                   a disposable NATS server with JetStream (the
//	                                   IMAGEGRAPH_* streams are deleted per scenario;
//	                                   never shared with the natsjs or e2e tests)
//	BOOELUO_ACC_ENGINE                 container CLI (e.g. "podman"), optional
//	BOOELUO_ACC_PG_CONTAINER, BOOELUO_ACC_NATS_CONTAINER
//	                                   container names for the outage scenarios
//	                                   (skipped when unset)
//	BOOELUO_ACC_BIN_DIR                optional: prebuilt role binaries
//	BOOELUO_ACC_RACE=1                 optional: build the binaries with -race
//	BOOELUO_POSTGRES_SCHEMA            optional: run every scenario in this schema
//	                                   instead of public (passed through to the
//	                                   roles; migrate then runs with -create-schema)

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/natsjs"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/postgres"
)

var roles = []string{"migrate", "api", "coordinator", "outbox", "worker-embedding"}

// binDir holds the built role binaries (TestMain).
var binDir string

// accSchema is the PostgreSQL schema the roles use: BOOELUO_POSTGRES_SCHEMA
// (inherited by the role processes) or public.
func accSchema() string {
	if v, ok := os.LookupEnv("BOOELUO_POSTGRES_SCHEMA"); ok {
		return v
	}
	return "public"
}

// newAccPool opens the test's own pool on dsn with the roles' search_path,
// so the test reads and writes the tables the roles use.
func newAccPool(dsn string) (*pgxpool.Pool, error) {
	pc, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		return nil, err
	}
	sp, err := postgres.SearchPath(accSchema())
	if err != nil {
		return nil, err
	}
	pc.ConnConfig.RuntimeParams["search_path"] = sp
	pc.MaxConns = 4
	return pgxpool.NewWithConfig(context.Background(), pc)
}

func accEnabled() bool { return os.Getenv("BOOELUO_TEST_ACCEPTANCE") == "1" }

func TestMain(m *testing.M) {
	if accEnabled() {
		dir, err := buildBinaries()
		if err != nil {
			fmt.Fprintln(os.Stderr, "build role binaries:", err)
			os.Exit(1)
		}
		binDir = dir
	}
	code := m.Run()
	if binDir != "" && os.Getenv("BOOELUO_ACC_BIN_DIR") == "" {
		_ = os.RemoveAll(binDir)
	}
	os.Exit(code)
}

func repoRoot() string {
	wd, _ := os.Getwd()
	return filepath.Clean(filepath.Join(wd, "..", ".."))
}

func buildBinaries() (string, error) {
	if d := os.Getenv("BOOELUO_ACC_BIN_DIR"); d != "" {
		return d, nil
	}
	dir, err := os.MkdirTemp("", "booeluo-acc-bin-")
	if err != nil {
		return "", err
	}
	for _, r := range roles {
		args := []string{"build"}
		if os.Getenv("BOOELUO_ACC_RACE") == "1" {
			args = append(args, "-race")
		}
		args = append(args, "-o", filepath.Join(dir, r), "./cmd/"+r)
		cmd := exec.Command("go", args...)
		cmd.Dir = repoRoot()
		if out, err := cmd.CombinedOutput(); err != nil {
			return "", fmt.Errorf("go build %s: %v\n%s", r, err, out)
		}
	}
	return dir, nil
}

func requireAcc(t *testing.T) {
	t.Helper()
	if !accEnabled() {
		t.Skip("BOOELUO_TEST_ACCEPTANCE=1 is required (run through tests/acceptance/faults.sh)")
	}
	for _, v := range []string{"BOOELUO_ACC_PG_ADMIN_DSN", "BOOELUO_ACC_NATS_URL", "BOOELUO_ACC_NATS_USER", "BOOELUO_ACC_NATS_PASSWORD"} {
		if os.Getenv(v) == "" {
			t.Fatalf("%s is required", v)
		}
	}
}

// freeAddr returns an unused loopback address.
func freeAddr(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	return ln.Addr().String()
}

// waitFor polls cond until it returns true or timeout elapses.
func waitFor(t *testing.T, what string, timeout time.Duration, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out after %s waiting for %s", timeout, what)
		}
		time.Sleep(100 * time.Millisecond)
	}
}

// ---------------------------------------------------------------------------
// Stack: one scenario's database, configuration and processes.

type stack struct {
	t        *testing.T
	dir      string
	db       string
	pool     *pgxpool.Pool // test's own pool on the scenario database
	pgHost   string
	pgPort   string
	natsURL  string // what the roles connect to (may be a proxy)
	apiAddr  string
	health   map[string]string
	cfgPath  string
	fixtures string
	staging  string
	client   *apiClient
	procs    map[string]*proc
	extraEnv map[string][]string
	tokens   [2]string
	mu       sync.Mutex
}

// stackOptions adjusts the generated configuration.
type stackOptions struct {
	// natsURL overrides the URL the roles use (for a proxy).
	natsURL string
	// uploadsQuota and uploadsMax override api.uploads.quota_bytes and
	// max_bytes.
	uploadsQuota int64
	uploadsMax   int64
}

func newStack(t *testing.T, o stackOptions) *stack {
	t.Helper()
	requireAcc(t)
	admin := os.Getenv("BOOELUO_ACC_PG_ADMIN_DSN")
	u, err := url.Parse(admin)
	if err != nil {
		t.Fatal(err)
	}
	s := &stack{t: t, dir: t.TempDir(), pgHost: u.Hostname(), pgPort: u.Port(), procs: map[string]*proc{},
		health: map[string]string{}, extraEnv: map[string][]string{}}
	if s.pgPort == "" {
		s.pgPort = "5432"
	}
	s.db = fmt.Sprintf("acc_%s_%d", strings.ToLower(strings.NewReplacer("/", "_", "-", "_").Replace(t.Name())), time.Now().UnixNano()%1e9)
	if len(s.db) > 60 {
		s.db = s.db[len(s.db)-60:]
		s.db = "a" + s.db[1:]
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	ac, err := pgx.Connect(ctx, admin)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := ac.Exec(ctx, "CREATE DATABASE "+pgx.Identifier{s.db}.Sanitize()); err != nil {
		t.Fatal(err)
	}
	_ = ac.Close(ctx)
	t.Cleanup(func() {
		// Stop processes first (registered later, so they run earlier).
		ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
		defer cancel()
		ac, err := pgx.Connect(ctx, admin)
		if err != nil {
			t.Logf("cleanup: %v", err)
			return
		}
		defer ac.Close(ctx)
		if _, err := ac.Exec(ctx, "DROP DATABASE IF EXISTS "+pgx.Identifier{s.db}.Sanitize()+" WITH (FORCE)"); err != nil {
			t.Logf("cleanup: drop database: %v", err)
		}
	})
	u.Path = "/" + s.db
	s.pool, err = newAccPool(u.String())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(s.pool.Close)

	// Secrets, fixtures (a private copy so tests may tamper with it) and
	// the staging directory.
	pw, _ := u.User.Password()
	secrets := filepath.Join(s.dir, "secrets")
	must(t, os.MkdirAll(secrets, 0o700))
	s.tokens = [2]string{"acc0client" + strings.Repeat("c", 40), "acc0admin" + strings.Repeat("a", 40)}
	for name, v := range map[string]string{"pg": pw, "nats": os.Getenv("BOOELUO_ACC_NATS_PASSWORD"),
		"client": s.tokens[0], "admin": s.tokens[1]} {
		must(t, os.WriteFile(filepath.Join(secrets, name), []byte(v+"\n"), 0o600))
	}
	s.fixtures = filepath.Join(s.dir, "fixtures")
	must(t, os.MkdirAll(filepath.Join(s.fixtures, "images"), 0o755))
	src, err := os.ReadFile(filepath.Join(repoRoot(), "testdata", "fixtures", "images", "gradient-4x4.ppm"))
	must(t, err)
	must(t, os.WriteFile(filepath.Join(s.fixtures, "images", "gradient-4x4.ppm"), src, 0o644))
	s.staging = filepath.Join(s.dir, "staging")
	must(t, os.MkdirAll(s.staging, 0o700))

	s.natsURL = os.Getenv("BOOELUO_ACC_NATS_URL")
	if o.natsURL != "" {
		s.natsURL = o.natsURL
	}
	s.apiAddr = freeAddr(t)
	for _, r := range []string{"coordinator", "outbox", "worker-embedding"} {
		s.health[r] = freeAddr(t)
	}
	quota, maxBytes := int64(64<<20), int64(1<<20)
	if o.uploadsQuota > 0 {
		quota = o.uploadsQuota
	}
	if o.uploadsMax > 0 {
		maxBytes = o.uploadsMax
	}
	s.cfgPath = filepath.Join(s.dir, "config.yaml")
	must(t, os.WriteFile(s.cfgPath, []byte(fmt.Sprintf(configTemplate,
		s.pgHost, s.pgPort, s.db, u.User.Username(), filepath.Join(secrets, "pg"),
		s.natsURL, os.Getenv("BOOELUO_ACC_NATS_USER"), filepath.Join(secrets, "nats"),
		s.fixtures, s.staging,
		s.apiAddr, filepath.Join(secrets, "admin"), filepath.Join(secrets, "client"),
		maxBytes, s.staging, quota, quota)), 0o600))
	s.client = newAPIClient(t, "http://"+s.apiAddr, s.tokens[0], s.tokens[1])
	s.resetStreams()
	return s
}

// configTemplate uses short, valid timings so recovery paths complete in
// seconds: lease 10s, renew 2s, store timeout 6s, drain 3s, coordinator
// and worker retry backoff 200ms-1s, outbox claim TTL 10s, heartbeat
// every second (stale after 3s).
const configTemplate = `log:
  level: info
  format: json
shutdown:
  timeout: 20s
health:
  heartbeat_interval: 1s
  stale_after: 3s
postgres:
  host: %s
  port: %s
  database: %s
  user: %s
  sslmode: disable
  max_conns: 6
  password_file: %s
nats:
  url: %s
  user: %s
  password_file: %s
  connect_timeout: 2s
  reconnect_wait: 500ms
  max_reconnects: 240
outbox:
  batch_size: 4
  poll_interval: 200ms
  publish_timeout: 2s
  claim_ttl: 10s
  max_attempts: 100
  backoff_base: 200ms
  backoff_max: 2s
coordinator:
  poll_interval: 200ms
  batch_size: 16
  reclaim_batch_size: 16
  stale_dispatch_after: 30s
  max_redispatches: 3
  retry_backoff_base: 200ms
  retry_backoff_max: 1s
worker:
  concurrency: 1
  lease_duration: 10s
  renew_interval: 2s
  handler_timeout: 30s
  store_timeout: 6s
  fetch_max_wait: 2s
  nak_delay: 1s
  drain_deadline: 3s
  retry_backoff_base: 200ms
  retry_backoff_max: 1s
  fixture_root: %s
  staging_root: %s
  max_input_bytes: 16777216
api:
  listen_address: %s
  principals:
    - name: admin
      role: admin
      token_file: %s
    - name: client
      role: client
      token_file: %s
  request_timeout: 10s
  sse:
    poll_interval: 100ms
    keepalive_interval: 5s
  uploads:
    enabled: true
    max_bytes: %d
    staging_root: %s
    quota_bytes: %d
    # One client fills the global quota in TestAccStagingAndInputFaults;
    # the per-principal share is covered by unit and integration tests.
    max_bytes_per_principal: %d
    allowed_formats: [png, jpeg, ppm]
`

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

// resetStreams deletes the IMAGEGRAPH_* streams so migrate provisions a
// clean topology for this scenario.
func (s *stack) resetStreams() {
	s.t.Helper()
	nc := s.natsConn()
	defer nc.Close()
	js, err := jetstream.New(nc)
	must(s.t, err)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	for _, name := range []string{natsjs.JobsStream, natsjs.EventsStream} {
		if err := js.DeleteStream(ctx, name); err != nil && !errors.Is(err, jetstream.ErrStreamNotFound) {
			s.t.Fatal(err)
		}
	}
}

// natsConn connects the test directly to the broker (never through a proxy).
func (s *stack) natsConn() *nats.Conn {
	s.t.Helper()
	nc, err := nats.Connect(os.Getenv("BOOELUO_ACC_NATS_URL"), nats.UserInfo(os.Getenv("BOOELUO_ACC_NATS_USER"),
		os.Getenv("BOOELUO_ACC_NATS_PASSWORD")), nats.Timeout(5*time.Second), nats.Name("acceptance-test"))
	must(s.t, err)
	return nc
}

// consumerInfo returns the embedding consumer's state.
func (s *stack) consumerInfo() *jetstream.ConsumerInfo {
	s.t.Helper()
	nc := s.natsConn()
	defer nc.Close()
	js, err := jetstream.New(nc)
	must(s.t, err)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	c, err := js.Consumer(ctx, natsjs.JobsStream, natsjs.EmbeddingConsumer)
	must(s.t, err)
	info, err := c.Info(ctx)
	must(s.t, err)
	return info
}

// streamInfo returns the jobs stream's state.
func (s *stack) streamInfo() *jetstream.StreamInfo {
	s.t.Helper()
	nc := s.natsConn()
	defer nc.Close()
	js, err := jetstream.New(nc)
	must(s.t, err)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	st, err := js.Stream(ctx, natsjs.JobsStream)
	must(s.t, err)
	info, err := st.Info(ctx)
	must(s.t, err)
	return info
}

// migrate runs the one-shot bootstrap like the Compose migrate service.
func (s *stack) migrate() {
	s.t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	args := []string{"-config", s.cfgPath, "-provision-nats", "-seed-profiles",
		"-fixture-root", s.fixtures, "-register-fixture", "images/gradient-4x4.ppm"}
	if accSchema() != "public" {
		// The scenario database is new: create the configured schema.
		args = append(args, "-create-schema")
	}
	cmd := exec.CommandContext(ctx, filepath.Join(binDir, "migrate"), args...)
	cmd.Env = append(os.Environ(), "BOOELUO_CONFIG=")
	out, err := cmd.CombinedOutput()
	if err != nil {
		s.t.Fatalf("migrate: %v\n%s", err, out)
	}
	if sc := accSchema(); sc != "public" {
		// The roles' tables are in the configured schema, not in public.
		if n := s.count(`SELECT count(*) FROM pg_tables WHERE tablename = 'jobs' AND schemaname = $1`, sc); n != 1 {
			s.t.Fatalf("schema %s: %d jobs tables", sc, n)
		}
		if n := s.count(`SELECT count(*) FROM pg_tables WHERE schemaname = 'public'`); n != 0 {
			s.t.Fatalf("public holds %d tables with postgres.schema %s", n, sc)
		}
	}
}

// up runs migrate and starts every long-running role, waiting until each
// reports ready through its own -healthcheck.
func (s *stack) up() {
	s.t.Helper()
	s.migrate()
	for _, r := range []string{"api", "coordinator", "outbox", "worker-embedding"} {
		s.start(r)
	}
	for _, r := range []string{"api", "coordinator", "outbox", "worker-embedding"} {
		s.waitReady(r)
	}
}

// proc is one running role process.
type proc struct {
	role string
	cmd  *exec.Cmd
	log  string
	done chan struct{}
	err  error
}

func (p *proc) exited() bool {
	select {
	case <-p.done:
		return true
	default:
		return false
	}
}

// exitCode returns the exit code (-1 when killed by a signal).
func (p *proc) exitCode() int {
	<-p.done
	if p.cmd.ProcessState == nil {
		return -1
	}
	return p.cmd.ProcessState.ExitCode()
}

// start launches a role (replacing a previous, exited instance).
func (s *stack) start(role string) *proc {
	s.t.Helper()
	s.mu.Lock()
	defer s.mu.Unlock()
	if old := s.procs[role]; old != nil && !old.exited() {
		s.t.Fatalf("%s is still running", role)
	}
	n := 0
	for {
		n++
		if _, err := os.Stat(filepath.Join(s.dir, fmt.Sprintf("%s.%d.log", role, n))); os.IsNotExist(err) {
			break
		}
	}
	logPath := filepath.Join(s.dir, fmt.Sprintf("%s.%d.log", role, n))
	f, err := os.Create(logPath)
	must(s.t, err)
	cmd := exec.Command(filepath.Join(binDir, role), "-config", s.cfgPath)
	cmd.Env = append(os.Environ(), "BOOELUO_CONFIG=")
	if a := s.health[role]; a != "" {
		cmd.Env = append(cmd.Env, "BOOELUO_HEALTH_LISTEN_ADDRESS="+a)
	}
	cmd.Env = append(cmd.Env, s.extraEnv[role]...)
	cmd.Stdout, cmd.Stderr = f, f
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	must(s.t, cmd.Start())
	p := &proc{role: role, cmd: cmd, log: logPath, done: make(chan struct{})}
	go func() {
		p.err = cmd.Wait()
		_ = f.Close()
		close(p.done)
	}()
	s.procs[role] = p
	s.t.Cleanup(func() {
		if !p.exited() {
			_ = p.cmd.Process.Kill()
			<-p.done
		}
		if b, _ := os.ReadFile(logPath); bytes.Contains(b, []byte("WARNING: DATA RACE")) {
			s.t.Errorf("%s reported a data race (see %s)", role, filepath.Base(logPath))
		}
		if s.t.Failed() {
			b, _ := os.ReadFile(logPath)
			if len(b) > 6000 {
				b = b[len(b)-6000:]
			}
			s.t.Logf("---- %s log (tail) ----\n%s", filepath.Base(logPath), b)
		}
	})
	return p
}

// healthcheck runs `<role> -healthcheck` like the container health check.
func (s *stack) healthcheck(role string) error {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, filepath.Join(binDir, role), "-config", s.cfgPath, "-healthcheck")
	cmd.Env = append(os.Environ(), "BOOELUO_CONFIG=")
	if a := s.health[role]; a != "" {
		cmd.Env = append(cmd.Env, "BOOELUO_HEALTH_LISTEN_ADDRESS="+a)
	}
	out, err := cmd.CombinedOutput()
	if err != nil {
		return fmt.Errorf("%v: %s", err, bytes.TrimSpace(out))
	}
	return nil
}

func (s *stack) waitReady(role string) {
	s.t.Helper()
	var last error
	deadline := time.Now().Add(90 * time.Second)
	for {
		if p := s.procs[role]; p != nil && p.exited() {
			s.t.Fatalf("%s exited during startup: %v", role, p.err)
		}
		if last = s.healthcheck(role); last == nil {
			return
		}
		if time.Now().After(deadline) {
			s.t.Fatalf("%s not ready: %v", role, last)
		}
		time.Sleep(200 * time.Millisecond)
	}
}

// kill sends SIGKILL and waits for the exit.
func (s *stack) kill(role string) {
	s.t.Helper()
	p := s.procs[role]
	_ = p.cmd.Process.Kill()
	select {
	case <-p.done:
	case <-time.After(10 * time.Second):
		s.t.Fatalf("%s did not die", role)
	}
}

// crash kills a role (SIGKILL) and then terminates its leftover database
// sessions. PostgreSQL notices a vanished client only at its next socket
// I/O: a statement held at a fault gate would otherwise still complete
// after the gate opens (an autocommit statement would even commit), which
// a real crash before sending it cannot do.
func (s *stack) crash(role string) {
	s.t.Helper()
	s.kill(role)
	app := "booeluo-" + role
	s.exec(`SELECT pg_terminate_backend(pid) FROM pg_stat_activity
	  WHERE datname = current_database() AND application_name = $1`, app)
	waitFor(s.t, app+" sessions gone", 10*time.Second, func() bool {
		return s.count(`SELECT count(*) FROM pg_stat_activity WHERE datname = current_database() AND application_name = $1`, app) == 0
	})
}

// term sends SIGTERM and returns the exit code and how long it took.
func (s *stack) term(role string, within time.Duration) (int, time.Duration) {
	s.t.Helper()
	p := s.procs[role]
	start := time.Now()
	must(s.t, p.cmd.Process.Signal(syscall.SIGTERM))
	select {
	case <-p.done:
	case <-time.After(within):
		_ = p.cmd.Process.Kill()
		<-p.done
		s.t.Fatalf("%s did not exit within %s after SIGTERM", role, within)
	}
	return p.exitCode(), time.Since(start)
}

// signal sends sig to a role without waiting.
func (s *stack) signal(role string, sig os.Signal) {
	s.t.Helper()
	must(s.t, s.procs[role].cmd.Process.Signal(sig))
}

// waitExit waits for a role to exit and returns its exit code.
func (s *stack) waitExit(role string, within time.Duration) int {
	s.t.Helper()
	p := s.procs[role]
	select {
	case <-p.done:
	case <-time.After(within):
		_ = p.cmd.Process.Kill()
		<-p.done
		s.t.Fatalf("%s did not exit within %s", role, within)
	}
	return p.exitCode()
}

// logLine returns the first line of the role's current log containing
// substr ("" when absent).
func (s *stack) logLine(role, substr string) string {
	s.t.Helper()
	b, err := os.ReadFile(s.procs[role].log)
	must(s.t, err)
	for _, l := range strings.Split(string(b), "\n") {
		if strings.Contains(l, substr) {
			return l
		}
	}
	return ""
}

// waitLog waits until the role's current log contains substr.
func (s *stack) waitLog(role, substr string, timeout time.Duration) {
	s.t.Helper()
	waitFor(s.t, role+" log line "+substr, timeout, func() bool { return s.logLine(role, substr) != "" })
}

// readyBody reads the role's /health/ready.
func (s *stack) readyBody(role string) (int, []string, error) {
	addr := s.health[role]
	if role == "api" {
		addr = s.apiAddr
	}
	resp, err := http.Get("http://" + addr + "/health/ready")
	if err != nil {
		return 0, nil, err
	}
	defer resp.Body.Close()
	var b struct {
		Status  string   `json:"status"`
		Failing []string `json:"failing"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&b); err != nil {
		return resp.StatusCode, nil, err
	}
	if (resp.StatusCode == 200) != (b.Status == "ready") {
		return resp.StatusCode, b.Failing, fmt.Errorf("status %q with HTTP %d", b.Status, resp.StatusCode)
	}
	return resp.StatusCode, b.Failing, nil
}

// waitReadyBody waits (readiness is cached for a second) until the role's
// /health/ready answers code with exactly the failing checks named.
func (s *stack) waitReadyBody(role string, code int, failing ...string) {
	s.t.Helper()
	var gotCode int
	var got []string
	var err error
	deadline := time.Now().Add(15 * time.Second)
	for {
		gotCode, got, err = s.readyBody(role)
		if err == nil && gotCode == code && strings.Join(got, ",") == strings.Join(failing, ",") {
			return
		}
		if time.Now().After(deadline) {
			s.t.Fatalf("%s /health/ready = %d failing %v (%v), want %d failing %v", role, gotCode, got, err, code, failing)
		}
		time.Sleep(100 * time.Millisecond)
	}
}

// alive fails the test when a role has exited.
func (s *stack) alive(roles ...string) {
	s.t.Helper()
	for _, r := range roles {
		if p := s.procs[r]; p == nil || p.exited() {
			s.t.Fatalf("%s is not running", r)
		}
	}
}

// count runs a count(*) query on the scenario database.
func (s *stack) count(q string, args ...any) int {
	s.t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	var n int
	must(s.t, s.pool.QueryRow(ctx, q, args...).Scan(&n))
	return n
}

// queryRow scans one row (failing the test on error).
func (s *stack) queryRow(q string, args []any, dst ...any) {
	s.t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	must(s.t, s.pool.QueryRow(ctx, q, args...).Scan(dst...))
}

func (s *stack) exec(q string, args ...any) {
	s.t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if _, err := s.pool.Exec(ctx, q, args...); err != nil {
		s.t.Fatal(err)
	}
}

// stepState returns the embedding step state of a job.
func (s *stack) stepState(jobID string) (state string, attempt int, expired bool) {
	s.t.Helper()
	s.queryRow(`SELECT state, attempt, coalesce(lease_expires_at < now(), false) FROM job_steps WHERE job_id = $1`,
		[]any{jobID}, &state, &attempt, &expired)
	return
}

// eventTypes returns a job's committed event types in cursor order.
func (s *stack) eventTypes(jobID string) []string {
	s.t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	rows, err := s.pool.Query(ctx, "SELECT type FROM job_events WHERE job_id = $1 ORDER BY seq", jobID)
	must(s.t, err)
	out, err := pgx.CollectRows(rows, pgx.RowTo[string])
	must(s.t, err)
	return out
}

func countOf(xs []string, x string) int {
	n := 0
	for _, v := range xs {
		if v == x {
			n++
		}
	}
	return n
}

// ---------------------------------------------------------------------------
// Fault gates: a trigger on the scenario database that makes one role's
// statement wait for an advisory lock held by the test. The role's
// transaction is then provably in progress (uncommitted) at a known point,
// so a crash can be injected there deterministically. Releasing the lock
// (or the test session ending) lets the statement proceed.

const gateLockKey = 424242

type gate struct {
	s    *stack
	conn *pgx.Conn
	app  string
}

// installGate creates the trigger: `timing` is e.g. "BEFORE UPDATE",
// `when` a trigger WHEN condition, app the role's application_name
// (booeluo-<role>). The test session takes the lock immediately.
func (s *stack) installGate(name, table, timing, when, app string) *gate {
	s.t.Helper()
	s.exec(`CREATE OR REPLACE FUNCTION acc_gate() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  IF current_setting('application_name') = TG_ARGV[0] THEN
    PERFORM pg_advisory_xact_lock_shared(` + strconv.Itoa(gateLockKey) + `);
  END IF;
  RETURN NEW;
END $$`)
	s.exec(fmt.Sprintf(`CREATE TRIGGER %s %s ON %s FOR EACH ROW WHEN (%s) EXECUTE FUNCTION acc_gate(%s)`,
		pgx.Identifier{name}.Sanitize(), timing, pgx.Identifier{table}.Sanitize(), when, quoteLiteral(app)))
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	cfg := s.pool.Config().ConnConfig.Copy()
	conn, err := pgx.ConnectConfig(ctx, cfg)
	must(s.t, err)
	if _, err := conn.Exec(ctx, "SELECT pg_advisory_lock($1)", gateLockKey); err != nil {
		s.t.Fatal(err)
	}
	g := &gate{s: s, conn: conn, app: app}
	s.t.Cleanup(g.release)
	return g
}

func quoteLiteral(v string) string { return "'" + strings.ReplaceAll(v, "'", "''") + "'" }

// waitBlocked waits until a session of the gated role waits on the lock.
func (g *gate) waitBlocked(timeout time.Duration) {
	g.s.t.Helper()
	waitFor(g.s.t, g.app+" blocked at the fault gate", timeout, func() bool {
		return g.s.count(`SELECT count(*) FROM pg_stat_activity WHERE datname = current_database()
		  AND application_name = $1 AND wait_event_type = 'Lock' AND wait_event = 'advisory'`, g.app) > 0
	})
}

// release unlocks the gate (idempotent).
func (g *gate) release() {
	if g.conn == nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = g.conn.Close(ctx) // ends the session: the session lock is released
	g.conn = nil
}

// ---------------------------------------------------------------------------
// TCP proxy: forwards a role's connection and can black-hole traffic
// (nothing forwarded in either direction) or drop only responses.

type proxyMode int

const (
	proxyPass proxyMode = iota
	proxyBlackhole
	proxyDropResponses
)

type proxy struct {
	t      *testing.T
	ln     net.Listener
	target string
	mu     sync.Mutex
	mode   proxyMode
	conns  map[net.Conn]struct{}
	closed bool
}

func newProxy(t *testing.T, target string) *proxy {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	must(t, err)
	p := &proxy{t: t, ln: ln, target: target, conns: map[net.Conn]struct{}{}}
	go p.accept()
	t.Cleanup(p.close)
	return p
}

func (p *proxy) addr() string { return p.ln.Addr().String() }

func (p *proxy) setMode(m proxyMode) {
	p.mu.Lock()
	p.mode = m
	p.mu.Unlock()
}

func (p *proxy) getMode() proxyMode {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.mode
}

// dropAll closes every proxied connection and returns to pass mode.
func (p *proxy) dropAll() {
	p.mu.Lock()
	for c := range p.conns {
		_ = c.Close()
	}
	p.conns = map[net.Conn]struct{}{}
	p.mode = proxyPass
	p.mu.Unlock()
}

func (p *proxy) close() {
	p.mu.Lock()
	p.closed = true
	p.mu.Unlock()
	_ = p.ln.Close()
	p.dropAll()
}

func (p *proxy) track(c net.Conn) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed {
		return false
	}
	p.conns[c] = struct{}{}
	return true
}

func (p *proxy) accept() {
	for {
		c, err := p.ln.Accept()
		if err != nil {
			return
		}
		up, err := net.DialTimeout("tcp", p.target, 5*time.Second)
		if err != nil {
			_ = c.Close()
			continue
		}
		if !p.track(c) || !p.track(up) {
			_ = c.Close()
			_ = up.Close()
			return
		}
		go p.pipe(c, up, false)
		go p.pipe(up, c, true)
	}
}

// pipe copies src to dst, dropping data according to the mode.
func (p *proxy) pipe(src, dst net.Conn, response bool) {
	defer func() { _ = src.Close(); _ = dst.Close() }()
	buf := make([]byte, 32<<10)
	for {
		n, err := src.Read(buf)
		if n > 0 {
			m := p.getMode()
			drop := m == proxyBlackhole || (m == proxyDropResponses && response)
			if !drop {
				if _, werr := dst.Write(buf[:n]); werr != nil {
					return
				}
			}
		}
		if err != nil {
			if !errors.Is(err, io.EOF) && !errors.Is(err, net.ErrClosed) {
				_ = err
			}
			return
		}
	}
}

// ---------------------------------------------------------------------------
// Container control for the infrastructure outage scenarios.

type containers struct {
	engine []string
	pg     string
	nats   string
}

func containerControl(t *testing.T, need ...string) containers {
	t.Helper()
	c := containers{engine: strings.Fields(os.Getenv("BOOELUO_ACC_ENGINE")),
		pg: os.Getenv("BOOELUO_ACC_PG_CONTAINER"), nats: os.Getenv("BOOELUO_ACC_NATS_CONTAINER")}
	if len(c.engine) == 0 {
		t.Skip("BOOELUO_ACC_ENGINE is not set; skipping infrastructure outage scenario")
	}
	for _, n := range need {
		if (n == "pg" && c.pg == "") || (n == "nats" && c.nats == "") {
			t.Skipf("container name for %s is not set; skipping", n)
		}
	}
	return c
}

func (c containers) run(t *testing.T, args ...string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	all := append(append([]string{}, c.engine[1:]...), args...)
	out, err := exec.CommandContext(ctx, c.engine[0], all...).CombinedOutput()
	if err != nil {
		t.Fatalf("%s %v: %v\n%s", c.engine[0], all, err, out)
	}
}

func (c containers) stop(t *testing.T, name string) { c.run(t, "stop", "-t", "10", name) }

func (c containers) start(t *testing.T, name string) { c.run(t, "start", name) }
