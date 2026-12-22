package metadata

import (
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/sukanemoero/booeluo-backend/internal/core/booru"
	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
)

func TestSuperseded(t *testing.T) {
	t0 := time.Unix(1700000000, 0).UTC()
	fetched := time.Unix(1800000000, 0).UTC()
	earlier, later := fetched.Add(-time.Second), fetched.Add(time.Second)
	mk := func(change int64, updated, fetch time.Time) Snapshot {
		return Snapshot{Change: change, UpstreamUpdatedAt: updated, FetchedAt: fetch}
	}
	for _, tc := range []struct {
		name     string
		obs, cur Snapshot
		want     bool
	}{
		{"change lower, time equal", mk(4, t0, fetched), mk(5, t0, earlier), true},
		{"time lower, change equal", mk(5, t0.Add(-time.Minute), fetched), mk(5, t0, earlier), true},
		{"both lower", mk(4, t0.Add(-time.Minute), fetched), mk(5, t0, earlier), true},
		{"change lower, time unknown", mk(4, time.Time{}, fetched), mk(5, t0, earlier), true},
		{"change higher, read earlier", mk(6, t0, fetched), mk(5, t0, later), false},
		{"time higher, read earlier", mk(5, t0.Add(time.Minute), fetched), mk(5, t0, later), false},
		{"contradictory", mk(6, t0.Add(-time.Minute), fetched), mk(5, t0, later), false},
		{"contradictory reversed", mk(4, t0.Add(time.Minute), fetched), mk(5, t0, later), false},
		{"equal, current read later", mk(5, t0, fetched), mk(5, t0, later), true},
		{"equal, current read earlier", mk(5, t0, fetched), mk(5, t0, earlier), false},
		{"equal, same read time", mk(5, t0, fetched), mk(5, t0, fetched), false},
		{"unknown, current read later", mk(0, time.Time{}, fetched), mk(0, time.Time{}, later), true},
		{"unknown, current read earlier", mk(0, time.Time{}, fetched), mk(0, time.Time{}, earlier), false},
		{"no obs fetch time", mk(5, t0, time.Time{}), mk(5, t0, later), false},
		{"no current fetch time", mk(5, t0, fetched), mk(5, t0, time.Time{}), false},
		{"current change unknown", mk(4, t0, fetched), mk(0, t0, earlier), false},
		// Microsecond precision (timestamptz): nanoseconds never order.
		{"updated differs below 1us", mk(5, t0.Add(999), fetched), mk(5, t0, earlier), false},
		{"updated lower below 1us", mk(5, t0, fetched), mk(5, t0.Add(999), earlier), false},
		{"fetch differs below 1us", mk(5, t0, fetched), mk(5, t0, fetched.Add(999)), false},
		{"fetch later by 1us", mk(5, t0, fetched.Add(999)), mk(5, t0, fetched.Add(1000)), true},
	} {
		if got := Superseded(tc.obs, tc.cur); got != tc.want {
			t.Errorf("%s: Superseded = %v, want %v", tc.name, got, tc.want)
		}
	}
	// A nanosecond value equals its database round trip (truncated).
	ns := time.Date(2026, 1, 1, 0, 0, 0, 123456789, time.UTC)
	if Superseded(mk(5, ns, fetched), mk(5, ns.Truncate(time.Microsecond), earlier)) ||
		Superseded(mk(5, ns.Truncate(time.Microsecond), fetched), mk(5, ns, earlier)) {
		t.Fatal("nanosecond upstream time orders against its truncated copy")
	}
}

func TestFetchedAtNotInDigest(t *testing.T) {
	a := Snapshot{Instance: "booru", PostID: 1, MD5: strings.Repeat("ab", 16)}
	b := a
	b.FetchedAt = time.Now()
	if a.Digest() != b.Digest() {
		t.Fatal("FetchedAt changed the digest")
	}
}

func TestValidate(t *testing.T) {
	base := func() Snapshot {
		return Snapshot{Instance: "booru", PostID: 1, Tags: []string{"cat"}, TagTypes: booru.TagTypes{"cat": "general"},
			FileExt: "png", MD5: strings.Repeat("ab", 16), Rating: booru.RatingSafe, Status: booru.PostActive,
			Source: "line one\nline two"}
	}
	if err := base().Validate(); err != nil {
		t.Fatal(err)
	}
	for name, edit := range map[string]func(*Snapshot){
		"nul tag":       func(s *Snapshot) { s.Tags = []string{"a\x00"} },
		"tab tag":       func(s *Snapshot) { s.Tags = []string{"a\tb"} },
		"c1 tag":        func(s *Snapshot) { s.Tags = []string{"a\u0085b"} },
		"del tag":       func(s *Snapshot) { s.Tags = []string{"a\x7f"} },
		"control type":  func(s *Snapshot) { s.TagTypes = booru.TagTypes{"cat": "gen\neral"} },
		"control typed": func(s *Snapshot) { s.TagTypes = booru.TagTypes{"c\rat": "general"} },
		"control ext":   func(s *Snapshot) { s.FileExt = "p\x1bng" },
		"long ext":      func(s *Snapshot) { s.FileExt = strings.Repeat("e", MaxFileExtBytes+1) },
		"nul source":    func(s *Snapshot) { s.Source = "a\x00" },
	} {
		s := base()
		edit(&s)
		if err := s.Validate(); !errors.Is(err, jobs.ErrInvalidArgument) {
			t.Errorf("%s: %v", name, err)
		}
	}
}

func TestEncodeTagTypesBound(t *testing.T) {
	tt := booru.TagTypes{}
	// Compact JSON: {"k":"v",...}; build exactly MaxTagTypesBytes.
	key := strings.Repeat("k", MaxTagTypesBytes-len(`{"":"v"}`))
	tt[key] = "v"
	out, err := EncodeTagTypes(tt)
	if err != nil || len(out) != MaxTagTypesBytes {
		t.Fatalf("at the bound: %d %v", len(out), err)
	}
	tt = booru.TagTypes{key + "k": "v"}
	if _, err := EncodeTagTypes(tt); !errors.Is(err, jobs.ErrInvalidArgument) {
		t.Fatalf("above the bound: %v", err)
	}
	if out, _ := EncodeTagTypes(booru.TagTypes{"<a>&": "x"}); out != `{"<a>&":"x"}` {
		t.Fatalf("html escaped: %s", out)
	}
}
