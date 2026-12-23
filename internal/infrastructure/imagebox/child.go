package imagebox

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"runtime"
	"runtime/debug"
	"syscall"

	"github.com/sukanemoero/booeluo-backend/internal/core/content"
	"github.com/sukanemoero/booeluo-backend/internal/core/relationships"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/imaging"
)

// maxRequestHeader bounds the JSON request header.
const maxRequestHeader = 256 << 10

// MaybeRunChild runs the child side when this process was started by a
// Runner, then exits; otherwise it returns immediately. Call it first in
// main (and TestMain).
func MaybeRunChild() {
	v, ok := os.LookupEnv(childEnv)
	if !ok {
		return
	}
	if v == "probe" {
		os.Exit(0)
	}
	os.Exit(child(os.Stdin, os.Stdout))
}

func child(stdin io.Reader, stdout io.Writer) (code int) {
	resp := Response{Protocol: ProtocolVersion, DecoderVersion: DecoderVersion}
	var n [4]byte
	if _, err := io.ReadFull(stdin, n[:]); err != nil {
		return 3
	}
	hl := binary.BigEndian.Uint32(n[:])
	if hl == 0 || hl > maxRequestHeader {
		return 3
	}
	head := make([]byte, hl)
	if _, err := io.ReadFull(stdin, head); err != nil {
		return 3
	}
	var req Request
	if err := json.Unmarshal(head, &req); err != nil || req.Protocol != ProtocolVersion {
		return 3
	}
	resp.Isolation = applyLimits(req)
	runtime.GOMAXPROCS(1)
	if err := req.Limits.Validate(); err != nil {
		return 3
	}
	data, err := io.ReadAll(io.LimitReader(stdin, req.Limits.MaxBytes+1))
	if err != nil {
		return 3
	}
	if int64(len(data)) > req.Limits.MaxBytes {
		resp.Problem = &imaging.Problem{Kind: imaging.KindLimit, Code: "too_many_bytes"}
		return writeResp(stdout, resp)
	}
	func() {
		defer func() {
			if r := recover(); r != nil {
				resp.Problem = &imaging.Problem{Kind: imaging.KindInvalid, Code: "decoder_panic", Detail: "decoder panicked"}
				resp.Structure, resp.Measurement, resp.Preview, resp.Derivatives = nil, nil, nil, nil
			}
		}()
		if err := handle(req, data, &resp); err != nil {
			if p, ok := imaging.AsProblem(err); ok {
				resp.Problem = p
			} else {
				resp.Problem = &imaging.Problem{Kind: imaging.KindInvalid, Code: "processing_failed", Detail: safeDetail(err)}
			}
		}
	}()
	return writeResp(stdout, resp)
}

func writeResp(w io.Writer, resp Response) int {
	b, err := json.Marshal(resp)
	if err != nil {
		return 4
	}
	if _, err := w.Write(b); err != nil {
		return 4
	}
	return 0
}

func safeDetail(err error) string {
	s := err.Error()
	if len(s) > 200 {
		s = s[:200]
	}
	return s
}

// applyLimits sets the child's own resource limits and reports its
// isolation. RLIMIT_AS bounds every allocation (a decoder asking for more
// fails or the runtime aborts with out of memory), RLIMIT_CPU bounds CPU
// time (SIGXCPU), RLIMIT_FSIZE 0 forbids growing any file, RLIMIT_NOFILE
// leaves only a few descriptors, RLIMIT_CORE 0 forbids core dumps.
func applyLimits(req Request) Isolation {
	iso := Isolation{Namespaces: os.Getpid() == 1, MemoryAS: req.MemoryBytes}
	set := func(res int, v uint64) error {
		return syscall.Setrlimit(res, &syscall.Rlimit{Cur: v, Max: v})
	}
	errs := []error{
		set(syscall.RLIMIT_CORE, 0),
		set(syscall.RLIMIT_FSIZE, 0),
		set(syscall.RLIMIT_NOFILE, 32),
	}
	if req.CPUSeconds > 0 {
		errs = append(errs, syscall.Setrlimit(syscall.RLIMIT_CPU, &syscall.Rlimit{Cur: req.CPUSeconds, Max: req.CPUSeconds + 1}))
	}
	if req.MemoryBytes > 0 {
		errs = append(errs, set(syscall.RLIMIT_AS, uint64(req.MemoryBytes)))
		debug.SetMemoryLimit(req.MemoryBytes / 2)
	}
	iso.Rlimits = errors.Join(errs...) == nil
	iso.NetworkUp = networkUp()
	return iso
}

// networkUp reports whether any non-loopback interface is up.
func networkUp() bool {
	ifs, err := net.Interfaces()
	if err != nil {
		return false
	}
	for _, i := range ifs {
		if i.Flags&net.FlagUp != 0 && i.Flags&net.FlagLoopback == 0 {
			return true
		}
	}
	return false
}

func handle(req Request, data []byte, resp *Response) error {
	switch req.Op {
	case opSelfTest:
		return nil
	case opCrash:
		os.Exit(7)
	case opSpin:
		for x := uint64(0); ; x++ {
			if x == 1<<63 {
				fmt.Fprint(io.Discard, x)
			}
		}
	case opAlloc:
		var keep [][]byte
		for {
			b := make([]byte, 64<<20)
			for i := range b {
				b[i] = 1
			}
			keep = append(keep, b)
		}
	}
	img, s, err := imaging.Decode(data, req.Limits)
	if err != nil {
		if s.Format != "" {
			resp.Structure = &s
		}
		return err
	}
	resp.Structure = &s
	switch req.Op {
	case OpValidate:
		if req.PreviewMaxSide > 0 {
			m := imaging.Orient(imaging.NRGBA64(img), s.ExifOrientation)
			mt, b, w, h, err := imaging.Preview(m, req.PreviewMaxSide)
			if err != nil {
				return err
			}
			sum := sha256.Sum256(b)
			resp.Preview = &Blob{MediaType: mt, Width: w, Height: h, SHA256: sum[:], Bytes: b}
		}
		return nil
	case OpMeasure:
		m := imaging.Orient(imaging.NRGBA64(img), s.ExifOrientation)
		mm, err := imaging.Measure(m, s, s.ExifOrientation)
		if err != nil {
			return err
		}
		resp.Measurement = &mm
		fp:=relationships.Compute(m)
		resp.Fingerprint=&fp
		return nil
	case OpDerive:
		if len(req.Profiles) == 0 || len(req.Profiles) > 8 {
			return errors.New("imagebox: derive needs 1..8 profiles")
		}
		m := imaging.Orient(imaging.NRGBA64(img), s.ExifOrientation)
		for _, p := range req.Profiles {
			var regions map[string]content.Rect
			if p.Kind == content.KindRegionCrop {
				regions = req.Regions
			}
			ds, err := imaging.Derive(m, s.ExifOrientation, imaging.DeriveRequest{Profile: p, Regions: regions, Source: &imaging.VerifiedImage{Bytes: data, Structure: s}})
			if err != nil {
				return err
			}
			for _, d := range ds {
				sum := d.SHA256
				resp.Derivatives = append(resp.Derivatives, Derivative{ProfileID: p.ID, RegionKey: d.RegionKey, Transform: d.Transform,
					Blob: Blob{MediaType: d.MediaType, Width: d.Width, Height: d.Height, SHA256: sum[:], Bytes: d.Bytes}})
			}
		}
		return nil
	}
	return fmt.Errorf("imagebox: unknown op %q", req.Op)
}
