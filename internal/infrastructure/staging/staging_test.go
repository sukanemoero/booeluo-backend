package staging

import (
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"

	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
	"github.com/sukanemoero/booeluo-backend/internal/core/staged"
)

func open(t *testing.T, quota int64) (*Store, string) {
	t.Helper()
	dir := t.TempDir()
	s, err := Open(dir, quota)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	return s, dir
}

// files lists every regular file under dir (relative, slash-separated).
func files(t *testing.T, dir string) []string {
	t.Helper()
	var out []string
	err := filepath.WalkDir(dir, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.Type().IsRegular() {
			rel, _ := filepath.Rel(dir, p)
			out = append(out, filepath.ToSlash(rel))
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return out
}

func stage(t *testing.T, s *Store, data, ext string) string {
	t.Helper()
	u, err := s.Begin(int64(len(data)))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := u.Write([]byte(data)); err != nil {
		t.Fatal(err)
	}
	key, err := u.Commit(ext)
	if err != nil {
		t.Fatal(err)
	}
	return key
}

func TestKeys(t *testing.T) {
	seen := map[string]bool{}
	for range 100 {
		k, err := NewKey("png")
		if err != nil {
			t.Fatal(err)
		}
		if !ValidKey(k) || seen[k] || jobs.ValidateStorageRef(k) != nil {
			t.Fatalf("key %q invalid or repeated", k)
		}
		seen[k] = true
	}
	if _, err := NewKey("../x"); !errors.Is(err, ErrInvalidKey) {
		t.Errorf("bad extension accepted: %v", err)
	}
	h := strings.Repeat("ab", 16)
	for _, k := range []string{
		"", "../" + h + ".png", "/ab/" + h + ".png", "ab/../" + h + ".png", "cd/" + h + ".png", "ab/" + h + ".gif",
		"ab/" + h + ".png/x", "AB/" + strings.ToUpper(h) + ".png", ".tmp/" + h + ".part", "ab//" + h + ".png", "ab/" + h[:30] + ".png",
	} {
		if ValidKey(k) {
			t.Errorf("ValidKey(%q) = true", k)
		}
	}
	if !ValidKey("ab/" + h + ".jpg") {
		t.Error("generated shape rejected")
	}
}

func TestCommitAbortAndUsage(t *testing.T) {
	s, dir := open(t, 100)
	key := stage(t, s, "hello", "ppm")
	b, err := os.ReadFile(filepath.Join(dir, filepath.FromSlash(key)))
	if err != nil || string(b) != "hello" {
		t.Fatalf("staged file = %q, %v", b, err)
	}
	if fi, _ := os.Stat(filepath.Join(dir, filepath.FromSlash(key))); fi.Mode().Perm() != fileMode {
		t.Errorf("mode = %v", fi.Mode().Perm())
	}
	if got := files(t, dir); len(got) != 1 || got[0] != key {
		t.Fatalf("files = %v", got)
	}
	if u := s.Usage(); u != (staged.Usage{Used: 5, Quota: 100}) {
		t.Fatalf("usage = %+v", u)
	}

	// Aborted uploads leave nothing and release the reservation.
	u, err := s.Begin(50)
	if err != nil {
		t.Fatal(err)
	}
	if got := s.Usage(); got.Reserved != 50 {
		t.Fatalf("reserved = %+v", got)
	}
	_, _ = u.Write([]byte("partial"))
	u.Abort()
	u.Abort()
	if _, err := u.Commit("png"); !errors.Is(err, ErrClosed) {
		t.Errorf("commit after abort: %v", err)
	}
	if got := files(t, dir); len(got) != 1 {
		t.Fatalf("files after abort = %v", got)
	}
	if got := s.Usage(); got.Reserved != 0 || got.Used != 5 {
		t.Fatalf("usage after abort = %+v", got)
	}
	// Abort after a successful commit is a no-op.
	u2, _ := s.Begin(1)
	_, _ = u2.Write([]byte("x"))
	k2, err := u2.Commit("png")
	if err != nil {
		t.Fatal(err)
	}
	u2.Abort()
	if _, err := os.Stat(filepath.Join(dir, filepath.FromSlash(k2))); err != nil {
		t.Fatalf("abort after commit removed the file: %v", err)
	}
	// Empty uploads are refused and removed.
	u3, _ := s.Begin(1)
	if _, err := u3.Commit("png"); err == nil {
		t.Error("empty upload committed")
	}
	if got := files(t, dir); len(got) != 2 {
		t.Fatalf("files = %v", got)
	}

	// Removal.
	if ok, err := s.Remove(key); !ok || err != nil {
		t.Fatalf("remove = %v %v", ok, err)
	}
	if ok, err := s.Remove(key); ok || err != nil {
		t.Fatalf("second remove = %v %v", ok, err)
	}
	if got := s.Usage(); got.Used != 1 {
		t.Fatalf("usage after remove = %+v", got)
	}
	if _, err := s.Remove("../etc/passwd"); !errors.Is(err, ErrInvalidKey) {
		t.Errorf("traversal key: %v", err)
	}
}

func TestQuotaAndReservation(t *testing.T) {
	s, dir := open(t, 10)
	u, err := s.Begin(6)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.Begin(5); !errors.Is(err, ErrQuotaExceeded) || !errors.Is(err, jobs.ErrStagingQuotaExceeded) {
		t.Fatalf("over quota: %v", err)
	}
	if _, err := u.Write([]byte("1234567")); !errors.Is(err, ErrReservationExceeded) {
		t.Fatalf("write beyond reservation: %v", err)
	}
	if _, err := u.Write([]byte("123456")); err != nil {
		t.Fatal(err)
	}
	if _, err := u.Commit("png"); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Begin(5); !errors.Is(err, ErrQuotaExceeded) {
		t.Fatalf("used bytes count against the quota: %v", err)
	}
	if _, err := s.Begin(4); err != nil {
		t.Fatalf("within quota: %v", err)
	}
	if _, err := s.Begin(0); err == nil {
		t.Error("zero reservation accepted")
	}
	if got := files(t, dir); len(got) != 2 { // committed + open temp
		t.Fatalf("files = %v", got)
	}
	if _, err := Open(dir, 0); err == nil {
		t.Error("zero quota accepted")
	}
}

func TestFaults(t *testing.T) {
	for _, c := range []struct {
		name string
		set  func(*Store, error)
		err  error
		want error
	}{
		{"disk full on write", func(s *Store, e error) { s.hooks.write = func() error { return e } }, syscall.ENOSPC, ErrNoSpace},
		{"quota on write", func(s *Store, e error) { s.hooks.write = func() error { return e } }, syscall.EDQUOT, jobs.ErrStagingFull},
		{"sync failure", func(s *Store, e error) { s.hooks.sync = func() error { return e } }, syscall.EIO, syscall.EIO},
		{"disk full on sync", func(s *Store, e error) { s.hooks.sync = func() error { return e } }, syscall.ENOSPC, ErrNoSpace},
		{"link failure", func(s *Store, e error) { s.hooks.link = func() error { return e } }, syscall.EIO, syscall.EIO},
	} {
		t.Run(c.name, func(t *testing.T) {
			s, dir := open(t, 100)
			c.set(s, c.err)
			u, err := s.Begin(10)
			if err != nil {
				t.Fatal(err)
			}
			_, werr := u.Write([]byte("data"))
			var cerr error
			if werr == nil {
				_, cerr = u.Commit("png")
			} else {
				u.Abort()
			}
			if err := errors.Join(werr, cerr); !errors.Is(err, c.want) {
				t.Fatalf("error = %v, want %v", err, c.want)
			}
			if strings.Contains(errors.Join(werr, cerr).Error(), dir) {
				t.Errorf("error leaks the root path")
			}
			if got := files(t, dir); len(got) != 0 {
				t.Fatalf("files left behind: %v", got)
			}
			if got := s.Usage(); got.Used != 0 || got.Reserved != 0 {
				t.Fatalf("usage = %+v", got)
			}
		})
	}
}

func TestScanAndRemoveTemp(t *testing.T) {
	s, dir := open(t, 1000)
	key := stage(t, s, "abc", "png")
	u, _ := s.Begin(10)
	_, _ = u.Write([]byte("tmp"))
	// Foreign entries are reported and never touched.
	outside := filepath.Join(t.TempDir(), "secret")
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	must(os.WriteFile(outside, []byte("secret"), 0o600))
	must(os.WriteFile(filepath.Join(dir, "README"), []byte("x"), 0o600))
	must(os.MkdirAll(filepath.Join(dir, "zz"), 0o750))
	must(os.Symlink(outside, filepath.Join(dir, key[:2], strings.Repeat(key[:2], 16)+".png")))
	must(os.Symlink(outside, filepath.Join(dir, TmpDir, strings.Repeat("cd", 16)+".part")))
	must(os.WriteFile(filepath.Join(dir, key[:2], "notes.txt"), []byte("x"), 0o600))

	res, err := s.Scan()
	if err != nil {
		t.Fatal(err)
	}
	if len(res.Files) != 1 || res.Files[0].Name != key || res.Files[0].Size != 3 || res.Bytes != 3 {
		t.Fatalf("files = %+v", res.Files)
	}
	if len(res.Temps) != 1 || !strings.HasSuffix(res.Temps[0].Name, ".part") {
		t.Fatalf("temps = %+v", res.Temps)
	}
	if res.Unexpected != 5 {
		t.Fatalf("unexpected = %d", res.Unexpected)
	}
	// Symbolic links are refused by removal; the target survives.
	if _, err := s.Remove(key[:2] + "/" + strings.Repeat(key[:2], 16) + ".png"); err == nil {
		t.Error("symlink removed")
	}
	if _, err := s.RemoveTemp(strings.Repeat("cd", 16) + ".part"); err == nil {
		t.Error("temp symlink removed")
	}
	if _, err := os.Stat(outside); err != nil {
		t.Fatal("symlink target touched")
	}
	if _, err := s.RemoveTemp("../" + key); !errors.Is(err, ErrInvalidKey) {
		t.Errorf("bad temp name: %v", err)
	}
	ok, err := s.RemoveTemp(res.Temps[0].Name)
	if !ok || err != nil {
		t.Fatalf("remove temp = %v %v", ok, err)
	}
	if ok, err := s.RemoveTemp(res.Temps[0].Name); ok || err != nil {
		t.Fatalf("remove missing temp = %v %v", ok, err)
	}

	// Scan resynchronizes the accounting with the disk.
	must(os.Remove(filepath.Join(dir, filepath.FromSlash(key))))
	if s.Usage().Used != 3 {
		t.Fatal("usage changed without a scan")
	}
	if _, err := s.Scan(); err != nil {
		t.Fatal(err)
	}
	if s.Usage().Used != 0 {
		t.Fatalf("usage after rescan = %+v", s.Usage())
	}
	// Reopening measures existing files.
	_ = stage(t, s, "12345", "jpg")
	s2, err := Open(dir, 1000)
	if err != nil {
		t.Fatal(err)
	}
	defer s2.Close()
	if s2.Usage().Used != 5 {
		t.Fatalf("reopened usage = %+v", s2.Usage())
	}
}

func TestOpenRequiresDirectory(t *testing.T) {
	if _, err := Open(filepath.Join(t.TempDir(), "missing"), 10); err == nil {
		t.Error("missing root accepted")
	}
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, TmpDir), []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := Open(dir, 10); err == nil {
		t.Error(".tmp file accepted as directory")
	}
}

// A scan that overlaps a commit or removal does not overwrite the
// accounting; the next quiet scan does.
func TestScanDuringMutation(t *testing.T) {
	s, dir := open(t, 1000)
	key := stage(t, s, "abcd", "png")
	if err := os.Remove(filepath.Join(dir, filepath.FromSlash(key))); err != nil {
		t.Fatal(err)
	}
	s.beginMutation()
	if _, err := s.Scan(); err != nil {
		t.Fatal(err)
	}
	if s.Usage().Used != 4 {
		t.Fatalf("scan during a mutation changed usage: %+v", s.Usage())
	}
	s.mu.Lock()
	s.endMutationLocked()
	s.mu.Unlock()
	if _, err := s.Scan(); err != nil {
		t.Fatal(err)
	}
	if s.Usage().Used != 0 {
		t.Fatalf("quiet scan did not resync: %+v", s.Usage())
	}
}

// Finalizing never replaces an existing file: a colliding key is retried,
// and when every attempt collides the upload fails with nothing replaced
// or left behind.
func TestCommitNeverReplaces(t *testing.T) {
	s, dir := open(t, 1000)
	existing := stage(t, s, "first", "png")
	fresh, _ := NewKey("png")
	keys := []string{existing, fresh}
	s.hooks.newKey = func(string) (string, error) {
		k := keys[0]
		if len(keys) > 1 {
			keys = keys[1:]
		}
		return k, nil
	}
	got := stage(t, s, "second", "png")
	if got != fresh {
		t.Fatalf("key = %s, want the retried key %s", got, fresh)
	}
	if b, _ := os.ReadFile(filepath.Join(dir, filepath.FromSlash(existing))); string(b) != "first" {
		t.Fatalf("existing file replaced: %q", b)
	}
	// Every attempt collides.
	s.hooks.newKey = func(string) (string, error) { return existing, nil }
	u, _ := s.Begin(5)
	_, _ = u.Write([]byte("third"))
	if _, err := u.Commit("png"); err == nil {
		t.Fatal("commit with only colliding keys succeeded")
	}
	if b, _ := os.ReadFile(filepath.Join(dir, filepath.FromSlash(existing))); string(b) != "first" {
		t.Fatalf("existing file replaced: %q", b)
	}
	if got := files(t, dir); len(got) != 2 {
		t.Fatalf("files = %v", got)
	}
	if u := s.Usage(); u.Used != 11 || u.Reserved != 0 {
		t.Fatalf("usage = %+v", u)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.mutating != 0 {
		t.Fatal("mutation left open")
	}
}
