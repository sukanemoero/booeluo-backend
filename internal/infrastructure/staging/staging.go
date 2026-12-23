// Package staging is the Processing-owned staging storage of mock uploads
// (source type staged_mock). It is a bounded scratch area, not permanent or
// backed-up image storage.
//
// Layout under the staging root (every name is generated here, never taken
// from a client):
//
//	.tmp/<32 hex>.part        upload in progress (or left by a crash)
//	<2 hex>/<32 hex>.<ext>    finalized file; the storage reference of one
//	                          asset revision ("ab/ab12...ef.png")
//
// The first two hex digits of the random name select the shard directory.
// Keys are random, not content-addressed: each asset revision owns exactly
// one file, so removing the file of one revision can never affect another
// asset with the same bytes.
//
// Durability (POSIX semantics, documented in README.md): bytes are written
// to a temporary file, the file is fsynced and closed, hard-linked into its
// shard directory under a new key (link fails instead of replacing an
// existing file), the temporary name is removed, and the shard and
// temporary directories (and the root, when the shard directory was just
// created) are fsynced. Only then does the API register the file in
// PostgreSQL. A crash before the link leaves a stale .part file; a crash
// after it leaves an orphan file without a database revision (possibly
// with a stale .part name of the same inode). Both are removed by the
// cleanup loop after a grace period.
//
// Every access goes through os.Root, so ".." and symbolic links cannot
// escape the root. Removal only ever touches names that match the
// generated patterns and are regular files (never a symbolic link or a
// directory); anything else in the root is reported and left alone.
//
// Quota: the API role is the only writer, so usage is accounted in
// process: bytes of finalized files (measured by a walk at Open and
// resynchronized by every Scan) plus reservations of uploads in progress.
// Begin refuses a reservation that would exceed the quota.
package staging

import (
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"regexp"
	"sync"
	"syscall"

	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
	"github.com/sukanemoero/booeluo-backend/internal/core/staged"
)

// TmpDir is the directory of uploads in progress, relative to the root.
const TmpDir = ".tmp"

// File modes. Files are readable by the owner and group (the worker runs as
// the same user in the Compose deployment and mounts the volume read-only).
const (
	fileMode = 0o640
	dirMode  = 0o750
)

// Errors.
var (
	// ErrQuotaExceeded: the reservation would exceed the staging quota.
	ErrQuotaExceeded = jobs.ErrStagingQuotaExceeded
	// ErrNoSpace: the file system is full (ENOSPC) or a file system quota
	// was hit (EDQUOT).
	ErrNoSpace = jobs.ErrStagingFull
	// ErrReservationExceeded: more bytes were written than reserved.
	ErrReservationExceeded = errors.New("staging: write exceeds the reservation")
	// ErrInvalidKey: the key is not a generated staging key.
	ErrInvalidKey = errors.New("staging: invalid key")
	// ErrClosed: the upload was already committed or aborted.
	ErrClosed = errors.New("staging: upload already finished")
)

var (
	keyRe  = regexp.MustCompile(`^([0-9a-f]{2})/([0-9a-f]{32})\.(png|jpg|ppm)$`)
	tmpRe  = regexp.MustCompile(`^[0-9a-f]{32}\.part$`)
	extRe  = regexp.MustCompile(`^(png|jpg|ppm)$`)
	nameRe = regexp.MustCompile(`^([0-9a-f]{32})\.(png|jpg|ppm)$`)
)

// ValidKey reports whether key is a generated staging key: a shard
// directory equal to the first two hex digits of a 32-hex-digit random name
// with a known extension. Such a key is always a valid, clean storage
// reference (jobs.ValidateStorageRef).
func ValidKey(key string) bool {
	m := keyRe.FindStringSubmatch(key)
	return m != nil && m[1] == m[2][:2]
}

// NewKey returns a new random key with extension ext (png, jpg or ppm).
func NewKey(ext string) (string, error) {
	if !extRe.MatchString(ext) {
		return "", fmt.Errorf("%w: extension %q", ErrInvalidKey, ext)
	}
	name, err := randomHex()
	if err != nil {
		return "", err
	}
	return name[:2] + "/" + name + "." + ext, nil
}

// keyAttempts bounds key allocation when a generated key already exists.
const keyAttempts = 3

func (s *Store) newKey(ext string) (string, error) {
	if h := s.hooks.newKey; h != nil {
		return h(ext)
	}
	return NewKey(ext)
}

func randomHex() (string, error) {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", fmt.Errorf("staging: random name: %w", err)
	}
	return hex.EncodeToString(b[:]), nil
}

// Store is an open staging root. It is safe for concurrent use.
type Store struct {
	root  *os.Root
	quota int64

	mu       sync.Mutex
	used     int64
	reserved int64
	// version counts finished file mutations (commit links, removals)
	// and mutating those in progress, so a scan that raced with one does
	// not overwrite the accounting (the next scan catches up).
	version  uint64
	mutating int

	// hooks inject faults in tests.
	hooks hooks
}

type hooks struct {
	newKey func(ext string) (string, error)
	write  func() error
	sync   func() error
	link   func() error
}

// Open opens dir (which must exist) as the staging root with a total quota
// of quotaBytes, creates the temporary directory if needed and measures the
// current usage.
func Open(dir string, quotaBytes int64) (*Store, error) {
	if quotaBytes < 1 {
		return nil, errors.New("staging: quota must be positive")
	}
	root, err := os.OpenRoot(dir)
	if err != nil {
		return nil, fmt.Errorf("staging: open root: %w", err)
	}
	s := &Store{root: root, quota: quotaBytes}
	if err := root.Mkdir(TmpDir, dirMode); err != nil && !errors.Is(err, fs.ErrExist) {
		_ = root.Close()
		return nil, fmt.Errorf("staging: create %s: %w", TmpDir, sanitize(err))
	}
	if fi, err := root.Lstat(TmpDir); err != nil || !fi.IsDir() {
		_ = root.Close()
		return nil, fmt.Errorf("staging: %s must be a directory", TmpDir)
	}
	if _, err := s.Scan(); err != nil {
		_ = root.Close()
		return nil, err
	}
	return s, nil
}

// Close releases the root.
func (s *Store) Close() error { return s.root.Close() }

// Usage returns the current usage.
func (s *Store) Usage() staged.Usage {
	s.mu.Lock()
	defer s.mu.Unlock()
	return staged.Usage{Used: s.used, Reserved: s.reserved, Quota: s.quota}
}

// Begin reserves reserve bytes of the quota and creates a temporary file.
// The returned upload (an *Upload) must be committed or aborted.
func (s *Store) Begin(reserve int64) (staged.Upload, error) {
	if reserve < 1 {
		return nil, errors.New("staging: reservation must be positive")
	}
	s.mu.Lock()
	if s.used+s.reserved+reserve > s.quota {
		s.mu.Unlock()
		return nil, ErrQuotaExceeded
	}
	s.reserved += reserve
	s.mu.Unlock()

	name, err := randomHex()
	if err == nil {
		name += ".part"
		var f *os.File
		f, err = s.root.OpenFile(TmpDir+"/"+name, os.O_WRONLY|os.O_CREATE|os.O_EXCL, fileMode)
		if err == nil {
			return &Upload{s: s, f: f, tmp: TmpDir + "/" + name, reserve: reserve}, nil
		}
		err = classify("create temporary file", err)
	}
	s.release(reserve)
	return nil, err
}

func (s *Store) release(n int64) {
	s.mu.Lock()
	s.reserved -= n
	s.mu.Unlock()
}

// Upload is a file being staged. Its methods are not safe for concurrent
// use.
type Upload struct {
	s       *Store
	f       *os.File
	tmp     string
	reserve int64
	n       int64
	done    bool
	// final is the linked key once Commit linked the file.
	final string
	// mutating is true between the link and the end of Commit.
	mutating bool
}

// Write appends to the temporary file.
func (u *Upload) Write(p []byte) (int, error) {
	if u.done {
		return 0, ErrClosed
	}
	if u.n+int64(len(p)) > u.reserve {
		return 0, ErrReservationExceeded
	}
	if h := u.s.hooks.write; h != nil {
		if err := h(); err != nil {
			return 0, classify("write", err)
		}
	}
	n, err := u.f.Write(p)
	u.n += int64(n)
	if err != nil {
		return n, classify("write", err)
	}
	return n, nil
}

// Size returns the bytes written so far.
func (u *Upload) Size() int64 { return u.n }

// Commit makes the file durable under a new random key with extension ext
// and returns the key: fsync and close the file, create the shard
// directory if needed, hard-link the file into it (never replacing an
// existing file; a colliding key is retried), remove the temporary name
// and fsync the affected directories. On error nothing is left behind (the
// temporary and linked names are removed) and the reservation is released.
func (u *Upload) Commit(ext string) (string, error) {
	if u.done {
		return "", ErrClosed
	}
	if u.n < 1 {
		u.Abort()
		return "", errors.New("staging: empty upload")
	}
	key, err := u.commit(ext)
	if err != nil {
		u.Abort()
		return "", err
	}
	u.done = true
	s := u.s
	s.mu.Lock()
	s.reserved -= u.reserve
	s.used += u.n
	s.endMutationLocked()
	u.mutating = false
	s.mu.Unlock()
	return key, nil
}

func (u *Upload) commit(ext string) (string, error) {
	s := u.s
	var err error
	if h := s.hooks.sync; h != nil {
		err = h()
	}
	if err == nil {
		err = u.f.Sync()
	}
	if cerr := u.f.Close(); err == nil {
		err = cerr
	}
	u.f = nil
	if err != nil {
		return "", classify("sync file", err)
	}
	if h := s.hooks.link; h != nil {
		if err := h(); err != nil {
			return "", classify("link", err)
		}
	}
	s.beginMutation()
	u.mutating = true
	// Hard-link the temporary file under a new key, then drop the
	// temporary name: unlike rename, link never replaces an existing file
	// (EEXIST), so a key collision can never destroy another upload. The
	// staging file system must support hard links (any local POSIX file
	// system does).
	var key string
	for range keyAttempts {
		k, err := s.newKey(ext)
		if err != nil {
			return "", err
		}
		shard := k[:2]
		created := false
		if err := s.root.Mkdir(shard, dirMode); err == nil {
			created = true
		} else if !errors.Is(err, fs.ErrExist) {
			return "", classify("create shard directory", err)
		}
		if fi, err := s.root.Lstat(shard); err != nil || !fi.IsDir() {
			return "", fmt.Errorf("staging: shard %s is not a directory", shard)
		}
		if created {
			if err := s.syncDir("."); err != nil {
				return "", err
			}
		}
		err = s.root.Link(u.tmp, k)
		if errors.Is(err, fs.ErrExist) {
			continue // collision: try another key
		}
		if err != nil {
			return "", classify("link", err)
		}
		key = k
		break
	}
	if key == "" {
		return "", errors.New("staging: could not allocate a unique key")
	}
	u.final = key // Abort now removes the finalized name too.
	if err := s.root.Remove(u.tmp); err != nil {
		return "", classify("remove temporary file", err)
	}
	u.tmp = ""
	if err := s.syncDir(key[:2]); err != nil {
		return "", err
	}
	if err := s.syncDir(TmpDir); err != nil {
		return "", err
	}
	return key, nil
}

func (s *Store) syncDir(dir string) error {
	d, err := s.root.Open(dir)
	if err != nil {
		return classify("open directory", err)
	}
	err = d.Sync()
	if cerr := d.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		return classify("sync directory", err)
	}
	return nil
}

// Abort removes the file (temporary, and linked by a failed Commit) and
// releases the reservation. It is idempotent.
func (u *Upload) Abort() {
	if u.done {
		return
	}
	u.done = true
	if u.f != nil {
		_ = u.f.Close()
	}
	if u.tmp != "" {
		_ = u.s.root.Remove(u.tmp)
	}
	if u.final != "" {
		_ = u.s.root.Remove(u.final)
	}
	s := u.s
	s.mu.Lock()
	s.reserved -= u.reserve
	if u.mutating {
		s.endMutationLocked()
		u.mutating = false
	}
	s.mu.Unlock()
}

func (s *Store) beginMutation() {
	s.mu.Lock()
	s.mutating++
	s.mu.Unlock()
}

func (s *Store) endMutationLocked() {
	s.mutating--
	s.version++
}

// Remove deletes the finalized file key. A missing file is not an error
// (removed=false). Only a regular file with a generated key is removed.
func (s *Store) Remove(key string) (removed bool, err error) {
	if !ValidKey(key) {
		return false, fmt.Errorf("%w: %q", ErrInvalidKey, key)
	}
	fi, err := s.root.Lstat(key)
	if errors.Is(err, fs.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return false, classify("stat", err)
	}
	if !fi.Mode().IsRegular() {
		return false, fmt.Errorf("staging: %s is not a regular file; left in place", key)
	}
	s.beginMutation()
	err = s.root.Remove(key)
	s.mu.Lock()
	defer s.mu.Unlock()
	s.endMutationLocked()
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return false, nil
		}
		return false, classify("remove", err)
	}
	s.used = max(0, s.used-fi.Size())
	return true, nil
}

// RemoveTemp deletes a temporary file (name as reported by Scan, without
// the directory). Only regular files with the generated pattern are
// removed; a missing file is not an error.
func (s *Store) RemoveTemp(name string) (bool, error) {
	if !tmpRe.MatchString(name) {
		return false, fmt.Errorf("%w: temporary %q", ErrInvalidKey, name)
	}
	p := TmpDir + "/" + name
	fi, err := s.root.Lstat(p)
	if errors.Is(err, fs.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return false, classify("stat", err)
	}
	if !fi.Mode().IsRegular() {
		return false, fmt.Errorf("staging: temporary %s is not a regular file; left in place", name)
	}
	if err := s.root.Remove(p); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return false, classify("remove", err)
	}
	return true, nil
}

// Scan lists finalized and temporary files without following symbolic
// links and resynchronizes the used-bytes accounting with the measured
// total (unless a commit or removal happened meanwhile; the next scan
// catches up).
func (s *Store) Scan() (staged.Listing, error) {
	s.mu.Lock()
	v := s.version
	s.mu.Unlock()

	var res staged.Listing
	top, err := s.readDir(".")
	if err != nil {
		return staged.Listing{}, err
	}
	for _, de := range top {
		name := de.Name()
		switch {
		case name == TmpDir && de.IsDir():
			tmps, err := s.readDir(TmpDir)
			if err != nil {
				return staged.Listing{}, err
			}
			for _, t := range tmps {
				if !t.Type().IsRegular() || !tmpRe.MatchString(t.Name()) {
					res.Unexpected++
					continue
				}
				if e, ok := s.entry(TmpDir+"/"+t.Name(), t.Name()); ok {
					res.Temps = append(res.Temps, e)
				}
			}
		case len(name) == 2 && isHex(name) && de.IsDir():
			files, err := s.readDir(name)
			if err != nil {
				return staged.Listing{}, err
			}
			for _, f := range files {
				key := name + "/" + f.Name()
				if !f.Type().IsRegular() || !nameRe.MatchString(f.Name()) || !ValidKey(key) {
					res.Unexpected++
					continue
				}
				if e, ok := s.entry(key, key); ok {
					res.Files = append(res.Files, e)
					res.Bytes += e.Size
				}
			}
		default:
			res.Unexpected++
		}
	}

	s.mu.Lock()
	if s.version == v && s.mutating == 0 {
		s.used = res.Bytes
	}
	s.mu.Unlock()
	return res, nil
}

// entry stats a listed file; a file removed meanwhile is skipped.
func (s *Store) entry(path, name string) (staged.File, bool) {
	fi, err := s.root.Lstat(path)
	if err != nil || !fi.Mode().IsRegular() {
		return staged.File{}, false
	}
	return staged.File{Name: name, Size: fi.Size(), ModTime: fi.ModTime()}, true
}

func (s *Store) readDir(dir string) ([]fs.DirEntry, error) {
	d, err := s.root.Open(dir)
	if err != nil {
		return nil, classify("open directory", err)
	}
	defer d.Close()
	des, err := d.ReadDir(-1)
	if err != nil {
		return nil, classify("read directory", err)
	}
	return des, nil
}

func isHex(s string) bool {
	for _, c := range s {
		if (c < '0' || c > '9') && (c < 'a' || c > 'f') {
			return false
		}
	}
	return true
}

// classify wraps a file system error: ENOSPC and EDQUOT become ErrNoSpace.
// Host paths are dropped so errors are safe to log.
func classify(op string, err error) error {
	if errors.Is(err, syscall.ENOSPC) || errors.Is(err, syscall.EDQUOT) {
		return fmt.Errorf("%w (%s)", ErrNoSpace, op)
	}
	return fmt.Errorf("staging: %s: %w", op, sanitize(err))
}

// sanitize drops path details of an *fs.PathError (paths are relative to
// the root anyway, but the root itself is never named).
func sanitize(err error) error {
	var pe *fs.PathError
	if errors.As(err, &pe) {
		return fmt.Errorf("%s %s: %w", pe.Op, pe.Path, pe.Err)
	}
	return err
}
