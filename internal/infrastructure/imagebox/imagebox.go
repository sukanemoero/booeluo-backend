// Package imagebox runs untrusted image decoding in a separate, bounded
// child process: the calling binary re-executes itself (os.Executable) with
// a marker environment variable, and the child applies resource limits to
// itself (address space, CPU time, open files, no file writes, no core
// dumps, one OS thread for Go code), optionally runs in fresh user,
// network, PID, IPC and UTS namespaces (no network at all), reads one
// request plus the image bytes from stdin and writes one bounded JSON
// response to stdout. The parent enforces a wall-clock timeout (SIGKILL of
// the whole process group) and an output bound, and never trusts a
// response that does not parse.
//
// Every binary that uses a Runner must call MaybeRunChild first thing in
// main (and test binaries in TestMain): when the process is a child it
// handles the request and exits.
//
// A crash of the decoder (native or Go runtime fatal error, kill on a
// limit) therefore never reaches the trusted worker or API process. This is
// process isolation with rlimits and namespaces, not a hardened sandbox:
// there is no seccomp filter and the child runs as the same user (mapped to
// itself inside the user namespace).
package imagebox

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/sukanemoero/booeluo-backend/internal/core/attributes"
	"github.com/sukanemoero/booeluo-backend/internal/core/content"
	"github.com/sukanemoero/booeluo-backend/internal/core/relationships"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/imaging"
)

// childEnv marks a child process; its value is the protocol version.
const childEnv = "BOOELUO_IMAGEBOX_CHILD"

// ProtocolVersion is the request/response protocol version.
const ProtocolVersion = "imagebox.v1"

// DecoderVersion identifies the validator/decoder stack (Go standard
// library decoders + the structural walk + this protocol). It is recorded
// with every security verdict and measurement.
const DecoderVersion = "go-stdlib-decoders+imaging-structure.v1+" + ProtocolVersion

// Op is a child operation.
type Op string

// Operations.
const (
	// OpValidate decodes the whole image under the limits and optionally
	// renders a safe re-encoded preview.
	OpValidate Op = "validate"
	// OpMeasure decodes, applies EXIF orientation and measures attributes.
	OpMeasure Op = "measure"
	// OpDerive decodes, orients and renders preprocessing derivatives.
	OpDerive Op = "derive"
	// opSelfTest reports the child's isolation (tests and startup checks).
	opSelfTest Op = "selftest"
	// opCrash makes the child exit abnormally (tests only).
	opCrash Op = "crash"
	// opSpin burns CPU forever (tests only).
	opSpin Op = "spin"
	// opAlloc allocates until killed (tests only).
	opAlloc Op = "alloc"
)

// Request is the child request (JSON, followed by the raw image bytes).
type Request struct {
	Protocol       string                      `json:"protocol"`
	Op             Op                          `json:"op"`
	Limits         imaging.Limits              `json:"limits"`
	MemoryBytes    int64                       `json:"memory_bytes"`
	CPUSeconds     uint64                      `json:"cpu_seconds"`
	PreviewMaxSide int                         `json:"preview_max_side,omitempty"`
	Profiles       []content.PreprocessProfile `json:"profiles,omitempty"`
	Regions        map[string]content.Rect     `json:"regions,omitempty"`
}

// Blob is an encoded output image.
type Blob struct {
	MediaType string `json:"media_type"`
	Width     int    `json:"width"`
	Height    int    `json:"height"`
	SHA256    []byte `json:"sha256"`
	Bytes     []byte `json:"bytes"`
}

// Derivative is one preprocessing output.
type Derivative struct {
	ProfileID string            `json:"profile_id"`
	RegionKey string            `json:"region_key"`
	Transform content.Transform `json:"transform"`
	Blob      Blob              `json:"blob"`
}

// Isolation reports what the child process ran under.
type Isolation struct {
	Namespaces bool  `json:"namespaces"`
	NetworkUp  bool  `json:"network_up"`
	Rlimits    bool  `json:"rlimits"`
	MemoryAS   int64 `json:"memory_as"`
}

// Response is the child response.
type Response struct {
	Protocol       string                  `json:"protocol"`
	DecoderVersion string                  `json:"decoder_version"`
	Problem        *imaging.Problem        `json:"problem,omitempty"`
	Structure      *imaging.Structure      `json:"structure,omitempty"`
	Measurement    *attributes.Measurement `json:"measurement,omitempty"`
	Fingerprint *relationships.Fingerprint `json:"fingerprint,omitempty"`
	Preview        *Blob                   `json:"preview,omitempty"`
	Derivatives    []Derivative            `json:"derivatives,omitempty"`
	Isolation      Isolation               `json:"isolation"`
}

// Errors of Run. A *imaging.Problem in a Response is the image's fault;
// these are the sandbox's outcomes.
var (
	// ErrUnavailable: the child could not be started or the protocol
	// failed (inconclusive; never a pass).
	ErrUnavailable = errors.New("imagebox: isolated decoder unavailable")
	// ErrCrashed: the child exited abnormally without a response
	// (inconclusive).
	ErrCrashed = errors.New("imagebox: isolated decoder crashed")
	// ErrResourceLimit: the child exceeded its wall-clock, CPU, memory or
	// output bound.
	ErrResourceLimit = errors.New("imagebox: isolated decoder exceeded a resource limit")
)

// IsolationMode selects namespace isolation.
type IsolationMode string

// Isolation modes.
const (
	// IsolateRequired: run in new user+network namespaces or fail
	// (ErrUnavailable).
	IsolateRequired IsolationMode = "required"
	// IsolateBestEffort: use namespaces when the kernel allows them,
	// otherwise rlimits only (the response reports which).
	IsolateBestEffort IsolationMode = "best_effort"
	// IsolateOff: rlimits only.
	IsolateOff IsolationMode = "off"
)

// Options configures a Runner.
type Options struct {
	// Executable is the binary to re-execute (default os.Executable()).
	Executable string
	// Image bounds the input (structural and decode limits).
	Image imaging.Limits
	// Timeout bounds one child (wall clock).
	Timeout time.Duration
	// MemoryBytes is the child's RLIMIT_AS (virtual address space).
	MemoryBytes int64
	// CPUSeconds is the child's RLIMIT_CPU.
	CPUSeconds uint64
	// MaxOutputBytes bounds the child's response.
	MaxOutputBytes int64
	// Concurrency bounds simultaneous children of this Runner.
	Concurrency int
	// Isolation selects namespace isolation (default best_effort).
	Isolation IsolationMode
}

// DefaultOptions returns provisional defaults sized for the 16 MiB /
// 16 Mpx upload limits (a 16 Mpx image needs about 128 MiB per 16-bit
// buffer; the Go runtime reserves address space up front).
func DefaultOptions() Options {
	return Options{Image: imaging.DefaultLimits(), Timeout: 30 * time.Second, MemoryBytes: 3 << 30, CPUSeconds: 30,
		MaxOutputBytes: 96 << 20, Concurrency: 2, Isolation: IsolateBestEffort}
}

// Validate checks the options.
func (o Options) Validate() error {
	if err := o.Image.Validate(); err != nil {
		return err
	}
	switch {
	case o.Timeout <= 0 || o.MemoryBytes < 256<<20 || o.CPUSeconds < 1 || o.MaxOutputBytes < 1<<20 || o.Concurrency < 1:
		return errors.New("imagebox: timeout, memory (>= 256 MiB), cpu seconds, max output (>= 1 MiB) and concurrency must be positive")
	}
	switch o.Isolation {
	case IsolateRequired, IsolateBestEffort, IsolateOff:
	default:
		return fmt.Errorf("imagebox: unknown isolation mode %q", o.Isolation)
	}
	return nil
}

// Runner starts bounded children.
type Runner struct {
	opts Options
	sem  chan struct{}

	nsOnce sync.Once
	nsOK   bool
}

// NewRunner returns a Runner.
func NewRunner(o Options) (*Runner, error) {
	if o.Isolation == "" {
		o.Isolation = IsolateBestEffort
	}
	if o.Executable == "" {
		exe, err := os.Executable()
		if err != nil {
			return nil, fmt.Errorf("imagebox: %w", err)
		}
		o.Executable = exe
	}
	if err := o.Validate(); err != nil {
		return nil, err
	}
	return &Runner{opts: o, sem: make(chan struct{}, o.Concurrency)}, nil
}

// Limits returns the image limits of r.
func (r *Runner) Limits() imaging.Limits { return r.opts.Image }

// Validate decodes data in a child and, when previewMaxSide > 0, renders a
// safe preview.
func (r *Runner) Validate(ctx context.Context, data []byte, previewMaxSide int) (Response, error) {
	return r.Run(ctx, Request{Op: OpValidate, PreviewMaxSide: previewMaxSide}, data)
}

// Measure measures the attributes of data in a child.
func (r *Runner) Measure(ctx context.Context, data []byte) (Response, error) {
	return r.Run(ctx, Request{Op: OpMeasure}, data)
}

// Derive renders derivatives of data in a child.
func (r *Runner) Derive(ctx context.Context, data []byte, profiles []content.PreprocessProfile, regions map[string]content.Rect) (Response, error) {
	return r.Run(ctx, Request{Op: OpDerive, Profiles: profiles, Regions: regions}, data)
}

// SelfTest starts a child that reports its isolation.
func (r *Runner) SelfTest(ctx context.Context) (Isolation, error) {
	resp, err := r.Run(ctx, Request{Op: opSelfTest}, nil)
	return resp.Isolation, err
}

// Run executes one request in a child. Limits, memory and CPU fields of req
// are filled from the Runner's options.
func (r *Runner) Run(ctx context.Context, req Request, data []byte) (Response, error) {
	if int64(len(data)) > r.opts.Image.MaxBytes {
		return Response{Protocol: ProtocolVersion, Problem: &imaging.Problem{Kind: imaging.KindLimit, Code: "too_many_bytes"}}, nil
	}
	select {
	case r.sem <- struct{}{}:
		defer func() { <-r.sem }()
	case <-ctx.Done():
		return Response{}, fmt.Errorf("%w: %v", ErrUnavailable, ctx.Err())
	}
	req.Protocol, req.Limits, req.MemoryBytes, req.CPUSeconds = ProtocolVersion, r.opts.Image, r.opts.MemoryBytes, r.opts.CPUSeconds
	head, err := json.Marshal(req)
	if err != nil {
		return Response{}, fmt.Errorf("%w: %v", ErrUnavailable, err)
	}
	ns := r.namespacesUsable()
	if r.opts.Isolation == IsolateRequired && !ns {
		return Response{}, fmt.Errorf("%w: namespaces required but not available", ErrUnavailable)
	}
	resp, err := r.start(ctx, head, data, ns && r.opts.Isolation != IsolateOff)
	if err != nil {
		return Response{}, err
	}
	if r.opts.Isolation == IsolateRequired && (!resp.Isolation.Namespaces || resp.Isolation.NetworkUp) {
		return Response{}, fmt.Errorf("%w: child did not run isolated", ErrUnavailable)
	}
	return resp, nil
}

// namespacesUsable probes once whether new user+net namespaces can be
// created (a tiny child under the same flags).
func (r *Runner) namespacesUsable() bool {
	if r.opts.Isolation == IsolateOff {
		return false
	}
	r.nsOnce.Do(func() {
		cmd := exec.Command(r.opts.Executable)
		cmd.Env = []string{childEnv + "=" + "probe"}
		cmd.SysProcAttr = nsAttr()
		r.nsOK = cmd.Run() == nil
	})
	return r.nsOK
}

func nsAttr() *syscall.SysProcAttr {
	uid, gid := os.Getuid(), os.Getgid()
	return &syscall.SysProcAttr{
		Cloneflags:                 syscall.CLONE_NEWUSER | syscall.CLONE_NEWNET | syscall.CLONE_NEWPID | syscall.CLONE_NEWIPC | syscall.CLONE_NEWUTS,
		UidMappings:                []syscall.SysProcIDMap{{ContainerID: uid, HostID: uid, Size: 1}},
		GidMappings:                []syscall.SysProcIDMap{{ContainerID: gid, HostID: gid, Size: 1}},
		GidMappingsEnableSetgroups: false,
		Setpgid:                    true,
		Pdeathsig:                  syscall.SIGKILL,
	}
}

func (r *Runner) start(ctx context.Context, head, data []byte, ns bool) (Response, error) {
	timer := time.NewTimer(r.opts.Timeout)
	defer timer.Stop()
	cmd := exec.Command(r.opts.Executable)
	cmd.Env = []string{childEnv + "=" + ProtocolVersion, "GOMAXPROCS=1", "GOTRACEBACK=none"}
	cmd.Dir = "/"
	if ns {
		cmd.SysProcAttr = nsAttr()
	} else {
		cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true, Pdeathsig: syscall.SIGKILL}
	}
	var in bytes.Buffer
	var n [4]byte
	binary.BigEndian.PutUint32(n[:], uint32(len(head)))
	in.Write(n[:])
	in.Write(head)
	in.Write(data)
	cmd.Stdin = &in
	out := &boundedBuffer{max: r.opts.MaxOutputBytes}
	cmd.Stdout = out
	var stderr boundedBuffer
	stderr.max = 4096
	cmd.Stderr = &stderr
	if err := cmd.Start(); err != nil {
		return Response{}, fmt.Errorf("%w: start: %v", ErrUnavailable, err)
	}
	done := make(chan error, 1)
	go func() { done <- cmd.Wait() }()
	var werr error
	timedOut, canceled := false, false
	select {
	case werr = <-done:
	case <-timer.C:
		timedOut = true
	case <-ctx.Done():
		canceled = true
	}
	if timedOut || canceled {
		_ = syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL)
		_ = cmd.Process.Kill()
		werr = <-done
	}
	if out.overflow {
		return Response{}, fmt.Errorf("%w: response exceeds %d bytes", ErrResourceLimit, r.opts.MaxOutputBytes)
	}
	if timedOut {
		return Response{}, fmt.Errorf("%w: wall-clock timeout %s", ErrResourceLimit, r.opts.Timeout)
	}
	if canceled {
		return Response{}, fmt.Errorf("%w: canceled: %v", ErrUnavailable, ctx.Err())
	}
	if werr != nil {
		var ee *exec.ExitError
		if errors.As(werr, &ee) {
			if st, ok := ee.Sys().(syscall.WaitStatus); ok && st.Signaled() &&
				(st.Signal() == syscall.SIGXCPU || st.Signal() == syscall.SIGKILL || st.Signal() == syscall.SIGSEGV && outOfMemory(stderr.String())) {
				return Response{}, fmt.Errorf("%w: child killed by %v", ErrResourceLimit, st.Signal())
			}
			if outOfMemory(stderr.String()) {
				return Response{}, fmt.Errorf("%w: child out of memory", ErrResourceLimit)
			}
		}
		return Response{}, fmt.Errorf("%w: %v", ErrCrashed, werr)
	}
	var resp Response
	dec := json.NewDecoder(bytes.NewReader(out.Bytes()))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&resp); err != nil || resp.Protocol != ProtocolVersion {
		return Response{}, fmt.Errorf("%w: invalid response", ErrCrashed)
	}
	if err := resp.verifyBlobs(); err != nil {
		return Response{}, fmt.Errorf("%w: %v", ErrCrashed, err)
	}
	return resp, nil
}

func outOfMemory(stderr string) bool {
	return strings.Contains(stderr, "out of memory") || strings.Contains(stderr, "cannot allocate memory") ||
		strings.Contains(stderr, "address space")
}

type boundedBuffer struct {
	bytes.Buffer
	max      int64
	overflow bool
}

func (b *boundedBuffer) Write(p []byte) (int, error) {
	if int64(b.Len()+len(p)) > b.max {
		b.overflow = true
		return 0, errors.New("imagebox: output bound exceeded")
	}
	return b.Buffer.Write(p)
}

var _ io.Writer = (*boundedBuffer)(nil)

// verifyBlobs re-checks every output digest in the trusted parent.
func (r Response) verifyBlobs() error {
	check := func(b *Blob) error {
		sum := sha256.Sum256(b.Bytes)
		if len(b.Bytes) == 0 || !bytes.Equal(sum[:], b.SHA256) || b.Width < 1 || b.Height < 1 ||
			(b.MediaType != "image/png" && b.MediaType != "image/jpeg") {
			return errors.New("output blob digest or shape mismatch")
		}
		return nil
	}
	if r.Preview != nil {
		if err := check(r.Preview); err != nil {
			return err
		}
	}
	for i := range r.Derivatives {
		if err := check(&r.Derivatives[i].Blob); err != nil {
			return err
		}
	}
	return nil
}
