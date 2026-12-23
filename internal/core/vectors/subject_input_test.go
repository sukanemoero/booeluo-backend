package vectors

import (
	"github.com/sukanemoero/booeluo-backend/internal/core/content"
	"testing"
)

func TestSubjectInputIdentity(t *testing.T) {
	ref := content.RevisionRef{AssetID: "00000000-0000-4000-8000-000000000001", Revision: 1, Generation: 1, StoredSHA256: [32]byte{1}}
	base := Input{Scope: ScopeText, Source: &ref, SnapshotID: "00000000-0000-4000-8000-000000000002", TextKind: TextSnapshot, TextDigest: [32]byte{1}}
	a, b := base, base
	a.SubjectRef = "00000000-0000-4000-8000-000000000003/s1"
	b.SubjectRef = "00000000-0000-4000-8000-000000000003/s2"
	if err := a.Validate(); err != nil {
		t.Fatal(err)
	}
	if err := b.Validate(); err != nil {
		t.Fatal(err)
	}
	if a.Key() == b.Key() || a.Key() == base.Key() {
		t.Fatal("subject source must be part of input identity")
	}
	a.SnapshotID = ""
	if a.Validate() == nil {
		t.Fatal("subject must bind snapshot")
	}
	mix := Input{Scope: ScopeEnriched, Source: &ref, SnapshotID: base.SnapshotID, ArtifactID: "00000000-0000-4000-8000-000000000004", TextKind: TextSnapshot, TextDigest: [32]byte{1}}
	if err := mix.Validate(); err != nil {
		t.Fatal(err)
	}
	mix.TextKind = ""
	mix.TextDigest = [32]byte{}
	if mix.Validate() == nil {
		t.Fatal("mixed input requires text digest")
	}
}
