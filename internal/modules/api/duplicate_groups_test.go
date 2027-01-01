package api

import (
	"context"
	"encoding/json"
	"slices"
	"strings"
	"testing"

	"github.com/sukanemoero/booeluo-backend/internal/core/federation"
	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
	"github.com/sukanemoero/booeluo-backend/internal/core/knowledge"
	"github.com/sukanemoero/booeluo-backend/internal/core/secrets"
	"github.com/sukanemoero/booeluo-backend/internal/core/views"
	"github.com/sukanemoero/booeluo-backend/internal/modules/aiwire"
)

type duplicateGroupsFake struct {
	AssetDetailStore
	list    func(knowledge.Viewer, string, string, int) ([]views.DuplicateGroup, error)
	resolve func(knowledge.Viewer, string, string, string, views.DuplicateResolution) error
}

func (f *duplicateGroupsFake) DuplicateGroups(_ context.Context, v knowledge.Viewer, instance, after string, fetch int) ([]views.DuplicateGroup, error) {
	return f.list(v, instance, after, fetch)
}

func (f *duplicateGroupsFake) ResolveDuplicateGroup(_ context.Context, v knowledge.Viewer, instance, id, version string, decision views.DuplicateResolution) error {
	return f.resolve(v, instance, id, version, decision)
}

const duplicateGroupsPath = "/v1/duplicate-groups"

func duplicateGroupsHTTP(t *testing.T, fake *duplicateGroupsFake) *s7a {
	t.Helper()
	h := newS7a(t, sessionOpts, func(st *Stores) {
		st.AssetDetails = fake
	})
	return h
}

func TestDuplicateGroupsHTTPList(t *testing.T) {
	calls := 0
	h := duplicateGroupsHTTP(t, &duplicateGroupsFake{
		list: func(v knowledge.Viewer, instance, after string, fetch int) ([]views.DuplicateGroup, error) {
			calls++
			if v.Principal != "client" || v.Admin || instance != "test-booru" {
				t.Fatalf("scope = %#v %s", v, instance)
			}
			switch {
			case after == "" && fetch == 2:
				return []views.DuplicateGroup{
					{ID: assetA, Version: "g1", Reason: "similar", Members: []views.DuplicateGroupMember{
						{AssetID: assetQ, Revision: 1}, {AssetID: testJobID, Revision: 2},
					}},
					{ID: assetQ},
				}, nil
			case after == assetA && fetch == 21:
				return nil, nil
			}
			t.Fatalf("unexpected boundary %q or fetch %d", after, fetch)
			return nil, nil
		},
	})

	if rec := h.do("GET", duplicateGroupsPath, "", "", nil); rec.Code != 401 {
		t.Fatalf("without principal = %d %s", rec.Code, rec.Body)
	}
	rec := h.do("GET", duplicateGroupsPath+"?limit=1", clientToken, "", nil)
	var out duplicateGroupPage
	decode(t, rec, &out)
	if rec.Code != 200 || len(out.Items) != 1 || out.Items[0].Members[1].Revision != 2 || out.Next == nil {
		t.Fatalf("first page = %d %s", rec.Code, rec.Body)
	}
	target := duplicateGroupsPath + "?cursor=" + *out.Next
	rec = h.do("GET", target, clientToken, "", nil)
	if rec.Code != 200 || strings.TrimSpace(rec.Body.String()) != `{"items":[],"next":null}` {
		t.Fatalf("last page = %d %s", rec.Code, rec.Body)
	}
	if rec := h.do("GET", target, adminToken, "", nil); rec.Code != 400 || errCode(t, rec) != "invalid_cursor" {
		t.Fatalf("another scope's cursor = %d %s", rec.Code, rec.Body)
	}
	for _, suffix := range []string{"?cursor=", "?limit=101", "?limit=1&limit=2", "?filter=exact"} {
		if rec := h.do("GET", duplicateGroupsPath+suffix, clientToken, "", nil); rec.Code != 400 {
			t.Fatalf("%s = %d %s", suffix, rec.Code, rec.Body)
		}
	}
	if calls != 2 {
		t.Fatalf("store calls = %d", calls)
	}

	h.srv.opts.AuthMode = federation.AuthModeIntegrated
	if _, enabled := h.srv.duplicateGroupsStore(); enabled {
		t.Fatal("integrated mode enabled a legacy-media reader")
	}
}

func TestDuplicateGroupsHTTPResolution(t *testing.T) {
	calls := 0
	h := duplicateGroupsHTTP(t, &duplicateGroupsFake{
		resolve: func(v knowledge.Viewer, instance, id, version string, decision views.DuplicateResolution) error {
			calls++
			if v.Principal != "client" || v.Admin || instance != "test-booru" || id != assetA || decision != "versions" {
				t.Fatalf("decision = %#v %s %s %s", v, instance, id, decision)
			}
			switch version {
			case "g1":
				return nil
			case "previous":
				return jobs.ErrConflict
			default:
				return jobs.ErrNotFound
			}
		},
	})
	target := duplicateGroupsPath + "/" + assetA + "/resolution"
	cookie, csrf := h.login(clientToken)
	body := `{"version":"g1","resolution":"versions"}`
	if rec := h.withCookie("POST", target, cookie, body, nil); rec.Code != 403 || errCode(t, rec) != "csrf_failed" {
		t.Fatalf("no CSRF token = %d %s", rec.Code, rec.Body)
	}
	rec := h.withCookie("POST", target, cookie, body, map[string]string{"X-CSRF-Token": csrf})
	var result duplicateGroupDecisionResult
	decode(t, rec, &result)
	if rec.Code != 200 || result.ID != assetA || result.Resolution != "versions" {
		t.Fatalf("resolution = %d %s", rec.Code, rec.Body)
	}
	for _, tc := range []struct {
		body string
		want int
	}{
		{`{"version":"previous","resolution":"versions"}`, 409},
		{`{"version":"unknown","resolution":"versions"}`, 404},
		{`{"resolution":"versions"}`, 400},
		{`{"version":"g1","resolution":"delete"}`, 400},
		{`{"version":"g1","resolution":"versions","principal":"other"}`, 400},
	} {
		if rec := h.do("POST", target, clientToken, tc.body, nil); rec.Code != tc.want {
			t.Fatalf("%s = %d %s, want %d", tc.body, rec.Code, rec.Body, tc.want)
		}
	}
	if calls != 3 {
		t.Fatalf("store calls = %d", calls)
	}
}

type duplicateSourceStub struct {
	batchLibrarySource
	err error
}

func (c *duplicateSourceStub) ReadRuntimeContext(context.Context, int64, int64, secrets.Secret) (federation.RuntimeContext, error) {
	conn := int64(10)
	return federation.RuntimeContext{
		SchemaVersion: 1, ResourceID: 3, RevisionID: 30, Kind: "profile",
		Revisions: []federation.RegistryRevision{
			{ID: conn, ResourceID: 1, Kind: "connection", CredentialVersion: 3, Settings: json.RawMessage(`{"protocol":"https-json","endpoint":"https://openrouter.example.invalid/api/v1","credential_ref":"security:demo","credential_version":3,"provider":"openrouter","dialect":"openai_v1","capabilities":["embeddings"],"routing":{"only":["google-ai-studio"],"data_collection":"deny"}}`)},
			{ID: 21, ResourceID: 2, Kind: "model", DependencyID: &conn, Settings: json.RawMessage(`{"model_code":"google/demo","capabilities":["embeddings"],"modalities":["text","image"],"embedding_dimensions":1536,"preprocessing_version":"conditional-v2"}`)},
			{ID: 30, ResourceID: 3, Kind: "profile", Settings: json.RawMessage(`{}`), Bindings: []federation.Binding{{Role: "embedding", ModelRevisionID: 21}}},
		},
		EffectiveBindings: []federation.EffectiveBinding{{Role: "embedding", ModelRevisionID: 21}},
	}, c.err
}

type nativeDuplicatesFake struct {
	duplicateGroupsFake
	space string
	owner string
	ids   []string
	reads int
	posts int
}

func (f *nativeDuplicatesFake) NativeDuplicateSources(_ context.Context, owner string) (map[int64]federation.NativeMediaLink, error) {
	f.owner = owner
	return map[int64]federation.NativeMediaLink{
		1: {AssetID: uxAssetA, Source: federation.NativeMediaSource{PostID: 1}},
		2: {AssetID: "hidden", Source: federation.NativeMediaSource{PostID: 2}},
		3: {AssetID: "changed", Source: federation.NativeMediaSource{PostID: 3}},
		4: {AssetID: uxAssetB, Source: federation.NativeMediaSource{PostID: 4}},
	}, nil
}

func (f *nativeDuplicatesFake) DuplicateProfilePins(_ context.Context, owner string, ids []string) ([][2]int64, error) {
	if owner != f.owner || !slices.Equal(ids, []string{uxAssetA, uxAssetB}) {
		return nil, jobs.ErrInvalidArgument
	}
	return [][2]int64{{3, 30}}, nil
}

func (f *nativeDuplicatesFake) NativeDuplicateGroups(_ context.Context, owner string, ids, profiles []string, _ string, _ int) ([]views.DuplicateGroup, error) {
	f.reads++
	f.ids = ids
	if owner != f.owner || !slices.Equal(profiles, []string{f.space}) {
		return nil, nil
	}
	return []views.DuplicateGroup{{ID: assetA, Version: "g1", Reason: "similar"}}, nil
}

func (f *nativeDuplicatesFake) ResolveNativeDuplicateGroup(_ context.Context, owner string, ids, profiles []string, id, version string, decision views.DuplicateResolution) error {
	if owner != f.owner || !slices.Equal(ids, f.ids) || !slices.Equal(profiles, []string{f.space}) || id != assetA || version != "g1" || decision != "versions" {
		return jobs.ErrNotFound
	}
	f.posts++
	return nil
}

func TestDuplicateGroupsNativeDelegation(t *testing.T) {
	h := newLibraryHarness(t)
	st := &nativeDuplicatesFake{}
	core := &duplicateSourceStub{batchLibrarySource: batchLibrarySource{&nativeSourceStub{}, &uxAttentionCore{}}}
	graph, _ := core.ReadRuntimeContext(t.Context(), 3, 30, secrets.Secret{})
	binding, err := aiwire.CompileCoreRuntimeBinding(graph, jobs.BindingEmbedding)
	if err != nil || binding.Space == nil {
		t.Fatalf("invalid synthetic profile: %v", err)
	}
	st.space = binding.Space.ID
	h.srv.st.NativeMediaSource = core
	h.srv.st.AssetDetails = st
	for _, tc := range []struct {
		scope, subject string
		status         int
		groups         int
	}{
		{"other", "alice", 403, 0},
		{"backend.jobs.read", "", 401, 0},
		{"backend.jobs.read", "bob", 403, 0},
		{"backend.jobs.read", "alice", 200, 0},
		{"backend.jobs.read", "alice-profile", 200, 1},
	} {
		r := h.do("GET", duplicateGroupsPath, tc.scope, "", map[string]string{"X-Core-Delegation-Token": tc.subject})
		var page duplicateGroupPage
		if r.Code != tc.status || (r.Code == 200 && (json.Unmarshal(r.Body.Bytes(), &page) != nil || len(page.Items) != tc.groups)) {
			t.Fatalf("got %d %s; want %d and %d groups", r.Code, r.Body, tc.status, tc.groups)
		}
	}
	if st.reads != 2 || !slices.Equal(st.ids, []string{uxAssetA, uxAssetB}) {
		t.Fatalf("unexpected store scope: %+v", st)
	}
	post := func(scope, subject string, want int) {
		t.Helper()
		r := h.do("POST", duplicateGroupsPath+"/"+assetA+"/resolution", scope, `{"version":"g1","resolution":"versions"}`, map[string]string{"X-Core-Delegation-Token": subject})
		if r.Code != want {
			t.Fatalf("decision got %d %s; want %d", r.Code, r.Body, want)
		}
	}
	post("backend.jobs.read", "alice-profile", 403)
	post("backend.jobs.write", "bob", 403)
	post("backend.jobs.write", "alice-profile", 200)
	core.err = federation.ErrForbidden
	post("backend.jobs.write", "alice-profile", 404)
	core.err = federation.ErrCoreUnavailable
	post("backend.jobs.write", "alice-profile", 503)
	if st.posts != 1 || len(core.uxAttentionCore.calls) != 5 {
		t.Fatalf("successful decisions=%d, live checks=%d", st.posts, len(core.uxAttentionCore.calls))
	}
}
