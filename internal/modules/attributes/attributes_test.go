package attributes_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"image/color"
	"os"
	"sync"
	"testing"

	coreattr "github.com/sukanemoero/booeluo-backend/internal/core/attributes"
	"github.com/sukanemoero/booeluo-backend/internal/core/booru"
	"github.com/sukanemoero/booeluo-backend/internal/core/content"
	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/artifactfs"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/imagebox"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/imaging"
	it "github.com/sukanemoero/booeluo-backend/internal/infrastructure/imaging/imagingtest"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/moebooru/mock"
	"github.com/sukanemoero/booeluo-backend/internal/modules/attributes"
	"github.com/sukanemoero/booeluo-backend/internal/runtime/worker"
)

func TestMain(m *testing.M) {
	imagebox.MaybeRunChild()
	os.Exit(m.Run())
}

const assetID = "00000000-0000-4000-8000-0000000000a1"

func meas(w, h int, mean float64, opaque float64) coreattr.Measurement {
	n, d := coreattr.ReduceAspect(w, h)
	m := coreattr.Measurement{OrientedWidth: w, OrientedHeight: h, AspectNum: n, AspectDen: d,
		AspectRatio: float64(n) / float64(d), Orientation: coreattr.OrientationOf(w, h), AlphaMode: coreattr.AlphaOpaque,
		OpaqueFraction: opaque}
	if opaque < 1 {
		m.AlphaMode = coreattr.AlphaExcluded
	}
	if opaque > 0 {
		m.Brightness = &coreattr.Brightness{Mean: mean, Median: mean, P05: mean, P95: mean}
	}
	return m
}

func TestClassify(t *testing.T) {
	p := attributes.DefaultPolicy()
	cases := []struct {
		m    coreattr.Measurement
		b    coreattr.BrightnessClass
		tags []string
	}{
		{meas(1920, 1080, 0.01, 1), coreattr.Dark, []string{"tech_landscape", "tech_aspect_16_9", "tech_dark"}},
		{meas(1080, 1920, 0.9, 1), coreattr.Bright, []string{"tech_portrait", "tech_aspect_9_16", "tech_bright"}},
		{meas(1000, 1000, 0.2, 1), coreattr.Mid, []string{"tech_square"}},
		{meas(1000, 1005, 0.2, 1), coreattr.Mid, []string{"tech_portrait", "tech_aspect_approx_1_1"}},
		{meas(1366, 768, 0.2, 1), coreattr.Mid, []string{"tech_landscape", "tech_aspect_approx_16_9"}},
		{meas(1920, 1200, 0.2, 1), coreattr.Mid, []string{"tech_landscape", "tech_aspect_16_10"}},
		{meas(1000, 3000, 0.2, 1), coreattr.Mid, []string{"tech_portrait"}},
		{meas(64, 64, 0, 0), coreattr.Undetermined, []string{"tech_square", "tech_transparent"}},
		{meas(300, 200, 0.01, 0.005), coreattr.Undetermined, []string{"tech_landscape", "tech_aspect_3_2", "tech_transparent"}},
		{meas(300, 200, 0.95, 0.5), coreattr.Bright, []string{"tech_landscape", "tech_aspect_3_2", "tech_bright", "tech_transparent"}},
	}
	for _, c := range cases {
		got, err := attributes.Classify(c.m, "00000000-0000-4000-8000-000000000001", p)
		if err != nil {
			t.Fatal(err)
		}
		if got.Brightness != c.b || !equal(got.TechnicalTags, c.tags) || got.PolicyVersion != attributes.PolicyVersion {
			t.Fatalf("%dx%d mean %v: %s %v", c.m.OrientedWidth, c.m.OrientedHeight, c.m.Brightness, got.Brightness, got.TechnicalTags)
		}
	}
	// Boundaries: thresholds are strict.
	if c, _ := attributes.Classify(meas(2, 1, 0.06, 1), "", p); c.Brightness != coreattr.Mid {
		t.Fatalf("0.06 -> %s", c.Brightness)
	}
	if c, _ := attributes.Classify(meas(2, 1, 0.0599, 1), "", p); c.Brightness != coreattr.Dark {
		t.Fatalf("0.0599 -> %s", c.Brightness)
	}
	if c, _ := attributes.Classify(meas(2, 1, 0.4501, 1), "", p); c.Brightness != coreattr.Bright {
		t.Fatalf("0.4501 -> %s", c.Brightness)
	}
	bad := p
	bad.DarkBelow = 0.5
	if _, err := attributes.Classify(meas(2, 1, 0.1, 1), "", bad); err == nil {
		t.Fatal("dark above bright accepted")
	}
}

func equal(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

// --- handler --------------------------------------------------------------------

type fakeStore struct {
	mu        sync.Mutex
	target    attributes.Target
	targetErr error
	results   []attributes.Result
}

func (f *fakeStore) Target(context.Context, jobs.Lease) (attributes.Target, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.target, f.targetErr
}

func (f *fakeStore) Complete(_ context.Context, _ jobs.Lease, r attributes.Result) (attributes.Committed, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.results = append(f.results, r)
	return attributes.Committed{MeasurementID: "00000000-0000-4000-8000-000000000009", Created: len(f.results) == 1}, nil
}

type env struct {
	store *fakeStore
	mock  *mock.Mock
	h     *attributes.Handler
	arts  *artifactfs.Store
}

func newEnv(t *testing.T, stored []byte, withArtifacts bool) *env {
	t.Helper()
	m := mock.New(mock.Options{Instance: "booru-test"})
	res, err := m.Upload(context.Background(), booru.UploadRequest{Body: bytes.NewReader(stored), Size: int64(len(stored)), Filename: "x.png"})
	if err != nil {
		t.Fatal(err)
	}
	st := &fakeStore{target: attributes.Target{Ref: content.RevisionRef{AssetID: assetID, Revision: 1, Generation: 1,
		StoredSHA256: sha256.Sum256(stored)}, Instance: "booru-test", PostID: res.PostID, StoredSize: int64(len(stored))}}
	box, err := imagebox.NewRunner(imagebox.DefaultOptions())
	if err != nil {
		t.Fatal(err)
	}
	o := attributes.Options{Policy: attributes.DefaultPolicy(), MaxInputBytes: 32 << 20}
	e := &env{store: st, mock: m}
	if withArtifacts {
		e.arts, err = artifactfs.Open(t.TempDir())
		if err != nil {
			t.Fatal(err)
		}
		o.Artifacts = e.arts
		o.Profiles = []content.PreprocessProfile{imaging.BuiltinProfiles()[imaging.ProfileWholeJPEG1536]}
	}
	e.h, err = attributes.New(st, m, box, o)
	if err != nil {
		t.Fatal(err)
	}
	return e
}

func task(plan string) worker.Task {
	return worker.Task{Job: jobs.Job{ID: "j", AssetID: assetID, AssetRevision: 1, AssetGeneration: 1, PlanVersion: plan},
		Step:  jobs.Step{ID: "s", JobID: "j", Name: jobs.P2AttributesStep, MaxAttempts: 5},
		Lease: jobs.Lease{JobID: "j", StepID: "s", Owner: "w", Attempt: 1, FencingToken: 1, DispatchGeneration: 1}}
}

func run(t *testing.T, e *env, plan string) error {
	t.Helper()
	c, err := e.h.Handle(context.Background(), task(plan))
	if err != nil {
		return err
	}
	return c(context.Background(), task(plan).Lease)
}

func TestHandleMeasuresStoredRevision(t *testing.T) {
	src := it.WithExifOrientation(it.JPEG(it.Solid(3000, 2000, color.NRGBA{R: 10, G: 10, B: 12, A: 255})), 6)
	e := newEnv(t, src, true)
	if err := run(t, e, jobs.P2SemanticPlanVersion); err != nil {
		t.Fatal(err)
	}
	if len(e.store.results) != 1 {
		t.Fatal("nothing committed")
	}
	r := e.store.results[0]
	m := r.Measurement
	if m.Source != e.store.target.Ref || m.OrientedWidth != 2000 || m.OrientedHeight != 3000 || m.ExifOrientation != 6 ||
		m.AspectNum != 2 || m.AspectDen != 3 || m.AlgorithmVersion != imaging.MeasureAlgorithmVersion {
		t.Fatalf("measurement %+v", m)
	}
	if r.Classification.Brightness != coreattr.Dark || !equal(r.Classification.TechnicalTags, []string{"tech_portrait", "tech_aspect_2_3", "tech_dark"}) {
		t.Fatalf("classification %+v", r.Classification)
	}
	if len(r.Artifacts) != 1 || len(r.Profiles) != 1 {
		t.Fatalf("artifacts %d profiles %d", len(r.Artifacts), len(r.Profiles))
	}
	a := r.Artifacts[0]
	if a.Transform.SourceWidth != 2000 || a.Transform.OutputHeight != 1536 || a.Transform.OutputWidth != 1024 || a.Source != m.Source {
		t.Fatalf("artifact %+v", a.Transform)
	}
	b, err := e.arts.Read(a.StorageRef, 8<<20)
	if err != nil || sha256.Sum256(b) != a.SHA256 {
		t.Fatalf("artifact bytes: %v", err)
	}
	uploads := 0
	for _, c := range e.mock.Calls() {
		if c.Op == mock.OpUpload {
			uploads++
		}
	}
	if uploads != 1 { // the fixture's own upload only
		t.Fatalf("attributes worker wrote to the Booru (%d uploads)", uploads)
	}
}

func TestHandleTransparentAndStoredMismatch(t *testing.T) {
	e := newEnv(t, it.PNG(it.Solid(40, 20, color.NRGBA{})), false)
	if err := run(t, e, jobs.P2SemanticPlanVersion); err != nil {
		t.Fatal(err)
	}
	r := e.store.results[0]
	if r.Measurement.Brightness != nil || r.Classification.Brightness != coreattr.Undetermined {
		t.Fatalf("transparent: %+v", r.Classification)
	}
	// The Booru serves other bytes than the verified stored revision.
	e2 := newEnv(t, it.PNG(it.Gradient(30, 30)), false)
	e2.store.target.Ref.StoredSHA256[0] ^= 1
	err := run(t, e2, jobs.P2SemanticPlanVersion)
	var f *worker.Failure
	if !errors.As(err, &f) || f.Code != attributes.CodeStoredMismatch || f.Class != jobs.ClassDataIntegrity {
		t.Fatalf("mismatch: %v", err)
	}
	if len(e2.store.results) != 0 {
		t.Fatal("mismatched content measured")
	}
}

func TestHandleFailures(t *testing.T) {
	e := newEnv(t, it.PNG(it.Gradient(30, 30)), false)
	if err := run(t, e, jobs.P1StorageMetadataPlanVersion); err == nil {
		t.Fatal("wrong plan accepted")
	}
	e.store.targetErr = attributes.ErrNotStored
	var f *worker.Failure
	if err := run(t, e, jobs.P2SemanticPlanVersion); !errors.As(err, &f) || f.Code != attributes.CodeNotStored {
		t.Fatalf("not stored: %v", err)
	}
	e.store.targetErr = jobs.ErrCanceled
	c, err := e.h.Handle(context.Background(), task(jobs.P2SemanticPlanVersion))
	if err != nil || c == nil || !errors.Is(c(context.Background(), jobs.Lease{}), jobs.ErrCanceled) {
		t.Fatalf("canceled: %v", err)
	}
	e.store.targetErr = nil
	e.mock.FailNext(mock.OpGetPosts, mock.FaultUnavailable)
	if err := run(t, e, jobs.P2SemanticPlanVersion); !errors.As(err, &f) || f.Category != jobs.CategoryTransient {
		t.Fatalf("booru down: %v", err)
	}
	if _, err := attributes.New(e.store, e.mock, nil, attributes.Options{Policy: attributes.DefaultPolicy(), MaxInputBytes: 1}); err == nil {
		t.Fatal("nil decoder accepted")
	}
}

func TestNativeOnlyAttributesReader(t *testing.T){
    data:=it.PNG(it.Solid(40,20,color.NRGBA{R:10,G:20,B:30,A:255}))
    st:=&fakeStore{target:attributes.Target{Native:true,PostID:42,StoredSize:int64(len(data)),Ref:content.RevisionRef{AssetID:assetID,Revision:1,Generation:1,StoredSHA256:sha256.Sum256(data)}}}
    box,err:=imagebox.NewRunner(imagebox.DefaultOptions());if err!=nil{t.Fatal(err)}
    calls:=0
    opts:=attributes.Options{Policy:attributes.DefaultPolicy(),MaxInputBytes:1<<20,ReadNative:func(_ context.Context,j jobs.Job,tgt attributes.Target)([]byte,error){
        calls++;if j.AssetID!=assetID||tgt.PostID!=42{t.Fatal("wrong original request")};return data,nil
    }}
    h,err:=attributes.New(st,nil,box,opts);if err!=nil{t.Fatal(err)}
    version,_:=jobs.ReprocessVersion(jobs.P2VisionStep)
    if err=run(t,&env{h:h,store:st},version);err!=nil{t.Fatal(err)}
    if calls!=1||len(st.results)!=1{t.Fatal("native original not measured")}
    st.target.Ref.StoredSHA256[0]^=1
    if err=run(t,&env{h:h,store:st},version);err==nil||len(st.results)!=1{t.Fatal("wrong bytes accepted")}
    st.target.Native=false
    if err=run(t,&env{h:h,store:st},version);err==nil{t.Fatal("legacy request accepted without legacy reader")}
}
