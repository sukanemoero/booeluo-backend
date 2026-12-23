// Package clamav is the malware.Scanner adapter for a self-hosted ClamAV
// clamd reached over TCP (loopback or an isolated internal network) or a
// Unix socket. It uses the NUL-terminated command forms: zPING, zVERSION
// and zINSTREAM with length-prefixed chunks and a zero-length terminator.
//
// Verified against clamd 1.5.5 (docker.io/clamav/clamav:1.5.5): replies are
// "stream: OK", "stream: <signature> FOUND", "INSTREAM size limit
// exceeded. ERROR" and "<reason> ERROR"; VERSION answers
// "ClamAV <engine>/<daily version>/<daily build time>". Anything else is
// inconclusive. clamd must run with AlertExceedsMax yes so content beyond a
// scan limit is reported (Heuristics.Limits.Exceeded.*) instead of silently
// passing, and StreamMaxLength at least MaxBytes.
package clamav

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/sukanemoero/booeluo-backend/internal/core/malware"
)

// Options configures a Client.
type Options struct {
	// Network is "tcp" or "unix".
	Network string
	// Address is host:port or a socket path.
	Address string
	// ConnectTimeout bounds dialing.
	ConnectTimeout time.Duration
	// ScanTimeout bounds one whole scan (send + verdict).
	ScanTimeout time.Duration
	// MaxBytes is the largest input scanned (must not exceed clamd's
	// StreamMaxLength; larger inputs are refused with ErrTooLarge).
	MaxBytes int64
	// ChunkBytes is the INSTREAM chunk size (default 64 KiB).
	ChunkBytes int
}

// Validate checks the options.
func (o Options) Validate() error {
	switch {
	case o.Network != "tcp" && o.Network != "unix":
		return errors.New("clamav: network must be tcp or unix")
	case o.Address == "":
		return errors.New("clamav: address is required")
	case o.ConnectTimeout <= 0 || o.ScanTimeout <= 0:
		return errors.New("clamav: timeouts must be positive")
	case o.MaxBytes < 1 || o.MaxBytes > 1<<31-1:
		return errors.New("clamav: max bytes must be 1..2^31-1")
	case o.ChunkBytes < 0 || o.ChunkBytes > 1<<20:
		return errors.New("clamav: chunk bytes must be at most 1 MiB")
	}
	return nil
}

// Client is a clamd client. It opens one connection per command.
type Client struct {
	o Options
}

// New returns a Client.
func New(o Options) (*Client, error) {
	if o.ChunkBytes == 0 {
		o.ChunkBytes = 64 << 10
	}
	if err := o.Validate(); err != nil {
		return nil, err
	}
	return &Client{o: o}, nil
}

var _ malware.Scanner = (*Client)(nil)

// MaxBytes implements malware.Scanner.
func (c *Client) MaxBytes() int64 { return c.o.MaxBytes }

// maxReply bounds a clamd reply.
const maxReply = 4096

func (c *Client) command(ctx context.Context, timeout time.Duration, cmd string, body func(net.Conn) error) (string, error) {
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	d := net.Dialer{Timeout: c.o.ConnectTimeout}
	conn, err := d.DialContext(ctx, c.o.Network, c.o.Address)
	if err != nil {
		return "", fmt.Errorf("%w: connect: %v", malware.ErrUnavailable, err)
	}
	defer conn.Close()
	if dl, ok := ctx.Deadline(); ok {
		_ = conn.SetDeadline(dl)
	}
	stop := context.AfterFunc(ctx, func() { _ = conn.SetDeadline(time.Now()) })
	defer stop()
	if _, err := conn.Write([]byte("z" + cmd + "\x00")); err != nil {
		return "", fmt.Errorf("%w: write: %v", malware.ErrUnavailable, err)
	}
	if body != nil {
		if err := body(conn); err != nil {
			return "", fmt.Errorf("%w: stream: %v", malware.ErrUnavailable, err)
		}
	}
	reply, err := io.ReadAll(io.LimitReader(conn, maxReply+1))
	if err != nil {
		return "", fmt.Errorf("%w: read: %v", malware.ErrUnavailable, err)
	}
	if len(reply) > maxReply {
		return "", fmt.Errorf("%w: reply exceeds %d bytes", malware.ErrInconclusive, maxReply)
	}
	i := bytes.IndexByte(reply, 0)
	if i < 0 {
		return "", fmt.Errorf("%w: reply is not NUL-terminated (connection cut)", malware.ErrUnavailable)
	}
	if i != len(reply)-1 {
		return "", fmt.Errorf("%w: more than one reply", malware.ErrInconclusive)
	}
	return string(reply[:i]), nil
}

// Ping checks that clamd answers.
func (c *Client) Ping(ctx context.Context) error {
	r, err := c.command(ctx, c.o.ConnectTimeout+5*time.Second, "PING", nil)
	if err != nil {
		return err
	}
	if r != "PONG" {
		return fmt.Errorf("%w: unexpected PING reply", malware.ErrInconclusive)
	}
	return nil
}

var versionRe = regexp.MustCompile(`^(ClamAV [0-9][0-9A-Za-z.+-]{0,40})/([0-9]{1,9})/(.{10,40})$`)

// Engine implements malware.Scanner (VERSION).
func (c *Client) Engine(ctx context.Context) (malware.Engine, error) {
	r, err := c.command(ctx, c.o.ConnectTimeout+5*time.Second, "VERSION", nil)
	if err != nil {
		return malware.Engine{}, err
	}
	return ParseVersion(r)
}

// ParseVersion parses a clamd VERSION reply. A reply without signature
// information ("ClamAV x.y.z" only: no database loaded) is inconclusive.
func ParseVersion(r string) (malware.Engine, error) {
	m := versionRe.FindStringSubmatch(r)
	if m == nil {
		return malware.Engine{}, fmt.Errorf("%w: VERSION reply without signature database information", malware.ErrInconclusive)
	}
	v, err := strconv.ParseInt(m[2], 10, 64)
	if err != nil || v < 1 {
		return malware.Engine{}, fmt.Errorf("%w: invalid signature version", malware.ErrInconclusive)
	}
	// clamd prints the daily build time with ctime() in UTC on the official
	// images ("Sun Nov 29 06:25:42 2026").
	t, err := time.Parse("Mon Jan _2 15:04:05 2006", strings.TrimSpace(m[3]))
	if err != nil {
		return malware.Engine{}, fmt.Errorf("%w: invalid signature time", malware.ErrInconclusive)
	}
	return malware.Engine{Name: m[1], SignatureVersion: v, SignatureTime: t.UTC()}, nil
}

var signatureRe = regexp.MustCompile(`^[A-Za-z0-9._:/+-]{1,200}$`)

// Scan implements malware.Scanner: it streams all of data with INSTREAM
// and reads the engine state before and after (a signature reload during
// the scan makes the result inconclusive).
func (c *Client) Scan(ctx context.Context, data []byte) (malware.Result, error) {
	if int64(len(data)) > c.o.MaxBytes {
		return malware.Result{}, fmt.Errorf("%w: %d bytes > %d", malware.ErrTooLarge, len(data), c.o.MaxBytes)
	}
	before, err := c.Engine(ctx)
	if err != nil {
		return malware.Result{}, err
	}
	start := time.Now()
	reply, err := c.command(ctx, c.o.ScanTimeout, "INSTREAM", func(conn net.Conn) error {
		var hdr [4]byte
		for off := 0; off < len(data); off += c.o.ChunkBytes {
			chunk := data[off:min(len(data), off+c.o.ChunkBytes)]
			binary.BigEndian.PutUint32(hdr[:], uint32(len(chunk)))
			if _, err := conn.Write(hdr[:]); err != nil {
				return err
			}
			if _, err := conn.Write(chunk); err != nil {
				return err
			}
		}
		binary.BigEndian.PutUint32(hdr[:], 0)
		_, err := conn.Write(hdr[:])
		return err
	})
	if err != nil {
		return malware.Result{}, err
	}
	res, err := ParseScanReply(reply)
	if err != nil {
		return malware.Result{}, err
	}
	after, err := c.Engine(ctx)
	if err != nil {
		return malware.Result{}, err
	}
	if after != before {
		return malware.Result{}, fmt.Errorf("%w: signatures changed during the scan", malware.ErrInconclusive)
	}
	res.Engine, res.ScannedBytes, res.Duration = before, int64(len(data)), time.Since(start)
	return res, nil
}

// ParseScanReply maps an INSTREAM reply to a result.
func ParseScanReply(r string) (malware.Result, error) {
	switch {
	case r == "stream: OK":
		return malware.Result{Outcome: malware.OutcomeClean}, nil
	case strings.HasSuffix(r, " ERROR"):
		if strings.Contains(r, "size limit exceeded") {
			return malware.Result{}, fmt.Errorf("%w: clamd stream limit exceeded", malware.ErrTooLarge)
		}
		return malware.Result{}, fmt.Errorf("%w: clamd reported an error", malware.ErrUnavailable)
	case strings.HasPrefix(r, "stream: ") && strings.HasSuffix(r, " FOUND"):
		sig := strings.TrimSuffix(strings.TrimPrefix(r, "stream: "), " FOUND")
		if !signatureRe.MatchString(sig) {
			return malware.Result{}, fmt.Errorf("%w: unparsable signature name", malware.ErrInconclusive)
		}
		out := malware.OutcomeDetected
		switch {
		case strings.HasPrefix(sig, "Heuristics.Limits.Exceeded"):
			out = malware.OutcomeLimitExceeded
		case strings.HasPrefix(sig, "Heuristics.") || strings.Contains(sig, ".PUA.") || strings.HasPrefix(sig, "PUA."):
			out = malware.OutcomeSuspicious
		}
		return malware.Result{Outcome: out, Signature: sig}, nil
	}
	return malware.Result{}, fmt.Errorf("%w: unrecognized reply", malware.ErrInconclusive)
}
