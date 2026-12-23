package clamav_test

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"image/color"
	"io"
	"net"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/sukanemoero/booeluo-backend/internal/core/malware"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/clamav"
	it "github.com/sukanemoero/booeluo-backend/internal/infrastructure/imaging/imagingtest"
)

// fakeClamd answers zPING/zVERSION/zINSTREAM with scripted replies.
type fakeClamd struct {
	ln       net.Listener
	versions atomic.Int32
	received atomic.Int64

	mu      sync.Mutex
	reply   func(data []byte) string
	version func(n int32) string
	delay   time.Duration
}

func (f *fakeClamd) set(fn func(f *fakeClamd)) {
	f.mu.Lock()
	defer f.mu.Unlock()
	fn(f)
}

func (f *fakeClamd) get() (func([]byte) string, func(int32) string, time.Duration) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.reply, f.version, f.delay
}

func newFake(t *testing.T) *fakeClamd {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	f := &fakeClamd{ln: ln,
		reply:   func([]byte) string { return "stream: OK" },
		version: func(int32) string { return "ClamAV 1.5.5/28203/Sun Dec  6 08:01:02 2026" }}
	t.Cleanup(func() { ln.Close() })
	go f.serve()
	return f
}

func (f *fakeClamd) serve() {
	for {
		c, err := f.ln.Accept()
		if err != nil {
			return
		}
		go f.handle(c)
	}
}

func (f *fakeClamd) handle(c net.Conn) {
	defer c.Close()
	var cmd []byte
	b := make([]byte, 1)
	for {
		if _, err := c.Read(b); err != nil {
			return
		}
		if b[0] == 0 {
			break
		}
		cmd = append(cmd, b[0])
	}
	reply, version, delay := f.get()
	switch string(cmd) {
	case "zPING":
		c.Write([]byte("PONG\x00"))
	case "zVERSION":
		c.Write([]byte(version(f.versions.Add(1)) + "\x00"))
	case "zINSTREAM":
		var data []byte
		for {
			var n [4]byte
			if _, err := io.ReadFull(c, n[:]); err != nil {
				return
			}
			l := binary.BigEndian.Uint32(n[:])
			if l == 0 {
				break
			}
			chunk := make([]byte, l)
			if _, err := io.ReadFull(c, chunk); err != nil {
				return
			}
			data = append(data, chunk...)
		}
		f.received.Store(int64(len(data)))
		time.Sleep(delay)
		r := reply(data)
		if r == "<cut>" {
			c.Write([]byte("stream: O"))
			return
		}
		c.Write([]byte(r + "\x00"))
	}
}

func client(t *testing.T, f *fakeClamd, timeout time.Duration) *clamav.Client {
	t.Helper()
	c, err := clamav.New(clamav.Options{Network: "tcp", Address: f.ln.Addr().String(), ConnectTimeout: time.Second,
		ScanTimeout: timeout, MaxBytes: 16 << 20, ChunkBytes: 1000})
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func TestParseVersion(t *testing.T) {
	e, err := clamav.ParseVersion("ClamAV 1.5.5/28196/Sun Nov 29 06:25:42 2026")
	if err != nil || e.Name != "ClamAV 1.5.5" || e.SignatureVersion != 28196 || e.SignatureTime.Day() != 29 || !e.Known() {
		t.Fatalf("%+v %v", e, err)
	}
	for _, bad := range []string{"ClamAV 1.5.5", "", "ClamAV 1.5.5/abc/Sun Nov 29 06:25:42 2026", "ClamAV 1.5.5/1/yesterday-ish time"} {
		if _, err := clamav.ParseVersion(bad); !errors.Is(err, malware.ErrInconclusive) {
			t.Fatalf("%q: %v", bad, err)
		}
	}
}

func TestParseScanReply(t *testing.T) {
	cases := map[string]struct {
		out malware.Outcome
		err error
	}{
		"stream: OK":                                                {out: malware.OutcomeClean},
		"stream: Eicar-Test-Signature FOUND":                        {out: malware.OutcomeDetected},
		"stream: Win.Trojan.Agent-1 FOUND":                          {out: malware.OutcomeDetected},
		"stream: Heuristics.Limits.Exceeded.MaxFileSize FOUND":      {out: malware.OutcomeLimitExceeded},
		"stream: Heuristics.Broken.Media.PNG.EOFReadingChunk FOUND": {out: malware.OutcomeSuspicious},
		"stream: PUA.Win.Packer.Upx FOUND":                          {out: malware.OutcomeSuspicious},
		"INSTREAM size limit exceeded. ERROR":                       {err: malware.ErrTooLarge},
		"stream: lstat() failed ERROR":                              {err: malware.ErrUnavailable},
		"stream: OK please":                                         {err: malware.ErrInconclusive},
		"stream: bad name; rm -rf FOUND":                            {err: malware.ErrInconclusive},
		"":                                                          {err: malware.ErrInconclusive},
	}
	for r, want := range cases {
		res, err := clamav.ParseScanReply(r)
		if want.err != nil {
			if !errors.Is(err, want.err) {
				t.Fatalf("%q: %v", r, err)
			}
			continue
		}
		if err != nil || res.Outcome != want.out {
			t.Fatalf("%q: %+v %v", r, res, err)
		}
	}
}

func TestScanAgainstFake(t *testing.T) {
	f := newFake(t)
	c := client(t, f, 2*time.Second)
	ctx := context.Background()
	if err := c.Ping(ctx); err != nil {
		t.Fatal(err)
	}
	img := it.PNG(it.Gradient(300, 200))
	res, err := c.Scan(ctx, img)
	if err != nil || res.Outcome != malware.OutcomeClean || res.ScannedBytes != int64(len(img)) || f.received.Load() != int64(len(img)) {
		t.Fatalf("clean: %+v %v (received %d)", res, err, f.received.Load())
	}
	if !res.Engine.Known() || res.Engine.SignatureVersion != 28203 {
		t.Fatalf("engine %+v", res.Engine)
	}
	f.set(func(f *fakeClamd) {
		f.reply = func(d []byte) string {
			if bytes.Contains(d, it.EICAR()) {
				return "stream: Eicar-Test-Signature FOUND"
			}
			return "stream: OK"
		}
	})
	if res, err := c.Scan(ctx, it.EICAR()); err != nil || res.Outcome != malware.OutcomeDetected || res.Signature != "Eicar-Test-Signature" {
		t.Fatalf("eicar: %+v %v", res, err)
	}
	// Too large for the configured stream limit: refused without sending.
	big := make([]byte, 16<<20+1)
	if _, err := c.Scan(ctx, big); !errors.Is(err, malware.ErrTooLarge) {
		t.Fatalf("too large: %v", err)
	}
	// Connection cut mid-reply: unavailable, never clean.
	f.set(func(f *fakeClamd) { f.reply = func([]byte) string { return "<cut>" } })
	if _, err := c.Scan(ctx, img); !errors.Is(err, malware.ErrUnavailable) {
		t.Fatalf("cut: %v", err)
	}
	// Timeout.
	f.set(func(f *fakeClamd) { f.reply = func([]byte) string { return "stream: OK" }; f.delay = 3 * time.Second })
	start := time.Now()
	if _, err := c.Scan(ctx, img); !errors.Is(err, malware.ErrUnavailable) || time.Since(start) > 2500*time.Millisecond {
		t.Fatalf("timeout: %v after %s", err, time.Since(start))
	}
	// Signatures reloaded during the scan.
	f.set(func(f *fakeClamd) {
		f.delay = 0
		f.version = func(n int32) string {
			if n%2 == 0 {
				return "ClamAV 1.5.5/28204/Sun Dec  6 10:00:00 2026"
			}
			return "ClamAV 1.5.5/28203/Sun Dec  6 08:01:02 2026"
		}
	})
	f.versions.Store(0)
	if _, err := c.Scan(ctx, img); !errors.Is(err, malware.ErrInconclusive) {
		t.Fatalf("reload: %v", err)
	}
	// No database loaded.
	f.set(func(f *fakeClamd) { f.version = func(int32) string { return "ClamAV 1.5.5" } })
	if _, err := c.Scan(ctx, img); !errors.Is(err, malware.ErrInconclusive) {
		t.Fatalf("no db: %v", err)
	}
	// Scanner down.
	f.ln.Close()
	if _, err := c.Scan(ctx, img); !errors.Is(err, malware.ErrUnavailable) {
		t.Fatalf("down: %v", err)
	}
}

// TestLive scans against a real clamd (BOOELUO_TEST_CLAMAV_ADDR, e.g. the
// r1-sec-clamav container on 127.0.0.1:55730). Only harmless inputs are
// used: synthetic images and the EICAR test string.
func TestLive(t *testing.T) {
	addr := os.Getenv("BOOELUO_TEST_CLAMAV_ADDR")
	if addr == "" {
		t.Skip("BOOELUO_TEST_CLAMAV_ADDR not set")
	}
	c, err := clamav.New(clamav.Options{Network: "tcp", Address: addr, ConnectTimeout: 2 * time.Second,
		ScanTimeout: 30 * time.Second, MaxBytes: 32 << 20})
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	if err := c.Ping(ctx); err != nil {
		t.Fatal(err)
	}
	e, err := c.Engine(ctx)
	if err != nil || !e.Known() {
		t.Fatalf("engine: %+v %v", e, err)
	}
	t.Logf("engine %s signatures %d built %s (age %s)", e.Name, e.SignatureVersion, e.SignatureTime.Format(time.RFC3339),
		time.Since(e.SignatureTime).Round(time.Minute))
	clean := it.PNG(it.Gradient(640, 480))
	if res, err := c.Scan(ctx, clean); err != nil || res.Outcome != malware.OutcomeClean {
		t.Fatalf("clean png: %+v %v", res, err)
	}
	if res, err := c.Scan(ctx, it.EICAR()); err != nil || res.Outcome != malware.OutcomeDetected ||
		!strings.Contains(strings.ToLower(res.Signature), "eicar") {
		t.Fatalf("eicar: %+v %v", res, err)
	}
	// EICAR appended to a valid PNG (a polyglot): what does clamd say?
	poly := it.Cat(clean, it.EICAR())
	res, err := c.Scan(ctx, poly)
	t.Logf("png+eicar tail: %+v %v", res.Outcome, err)
	if err == nil && res.Outcome == malware.OutcomeClean {
		t.Log("clamd does not flag EICAR appended to a PNG; the structural validator rejects the trailing data instead")
	}
	jpg := it.JPEG(it.Solid(64, 64, color.NRGBA{R: 9, G: 9, B: 9, A: 255}))
	if res, err := c.Scan(ctx, jpg); err != nil || res.Outcome != malware.OutcomeClean {
		t.Fatalf("clean jpeg: %+v %v", res, err)
	}
}
