package provider

import (
	"crypto/sha256"
	"errors"
	"slices"
	"strings"
	"testing"
	"unicode/utf8"

	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
)

func TestNormalizeTag(t *testing.T) {
	for in, want := range map[string]string{" Red Umbrella ": "red_umbrella", "1girl": "1girl", "傘": "傘", "smile!": "smile!"} {
		if got, err := NormalizeTag(in); err != nil || got != want {
			t.Errorf("%q -> %q %v", in, got, err)
		}
	}
	for _, in := range []string{"", "rating:explicit", "-tag", "~or", "https://x", "a/b", `a\b`, "a*", strings.Repeat("a", 49), "a\x00b", "<b>"} {
		if _, err := NormalizeTag(in); err == nil {
			t.Errorf("%q accepted", in)
		}
	}
}

func TestImageValidate(t *testing.T) {
	d := []byte("img")
	im := Image{MediaType: MediaJPEG, Data: d, SHA256: sha256.Sum256(d), Width: 1536, Height: 900}
	if err := im.Validate(DefaultMaxLongSide, DefaultMaxImageBytes); err != nil {
		t.Fatal(err)
	}
	big := im
	big.Width = 1537
	if err := big.Validate(DefaultMaxLongSide, DefaultMaxImageBytes); err == nil {
		t.Fatal("long side bound not enforced")
	}
	gif := im
	gif.MediaType = "image/gif"
	if err := gif.Validate(DefaultMaxLongSide, DefaultMaxImageBytes); err == nil {
		t.Fatal("gif accepted")
	}
	bad := im
	bad.SHA256[0] ^= 1
	if err := bad.Validate(DefaultMaxLongSide, DefaultMaxImageBytes); !errors.Is(err, jobs.ErrInputMismatch) {
		t.Fatal(err)
	}
}

func TestClassificationAndCaption(t *testing.T) {
	ok := Classification{Domain: "mixed", Medium: "3d", Subjects: []string{"character", "text"}, Composition: "manga"}
	if err := ValidateClassification(ok); err != nil {
		t.Fatal(err)
	}
	for _, c := range []Classification{
		{Domain: "anime", Medium: "3d", Composition: "manga"},
		{Domain: "acg", Medium: "3d", Composition: "manga", Subjects: []string{"character", "character"}},
		{Domain: "acg", Medium: "3d", Composition: "manga", Subjects: []string{"person"}},
	} {
		if ValidateClassification(c) == nil {
			t.Errorf("%+v accepted", c)
		}
	}
	if _, err := ValidateCaption("line\x07bell"); err == nil {
		t.Fatal("control char accepted")
	}
	if s, err := ValidateCaption("  ok  "); err != nil || s != "ok" {
		t.Fatal(s, err)
	}
	if (EmbedItem{}).Modality() != "empty" || (EmbedItem{Text: "x", Image: &Image{}}).Modality() != "mixed" {
		t.Fatal("modality")
	}
}

func TestNormalizeClassification(t *testing.T) {
	cases := []struct {
		name   string
		in     Classification
		want   Classification
		fields []string
	}{
		{"exact", Classification{Domain: "acg", Medium: "illustration", Subjects: []string{"character"}, Composition: "single_scene"},
			Classification{Domain: "acg", Medium: "illustration", Subjects: []string{"character"}, Composition: "single_scene"}, []string{}},
		{"case and spacing", Classification{Domain: " ACG ", Medium: "Illustration", Subjects: []string{"Character"}, Composition: "Single Scene"},
			Classification{Domain: "acg", Medium: "illustration", Subjects: []string{"character"}, Composition: "single_scene"},
			[]string{"composition", "domain", "medium", "subjects"}},
		{"hyphen", Classification{Domain: "general", Medium: "pixel-art", Subjects: []string{}, Composition: "single-scene"},
			Classification{Domain: "general", Medium: "pixel_art", Subjects: []string{}, Composition: "single_scene"},
			[]string{"composition", "medium"}},
		{"out of vocabulary", Classification{Domain: "anime", Medium: "digital painting", Subjects: []string{"human", "girl"}, Composition: "portrait"},
			Classification{Domain: "unknown", Medium: "unknown", Subjects: []string{"other"}, Composition: "unknown"},
			[]string{"composition", "domain", "medium", "subjects"}},
		{"duplicates", Classification{Domain: "acg", Medium: "illustration", Subjects: []string{"character", "character", "Character", "animal"}, Composition: "manga"},
			Classification{Domain: "acg", Medium: "illustration", Subjects: []string{"character", "animal"}, Composition: "manga"},
			[]string{"subjects"}},
		{"too many", Classification{Domain: "mixed", Medium: "mixed", Subjects: []string{"character", "landscape", "architecture", "animal", "object", "text", "other", "character"}, Composition: "collage"},
			Classification{Domain: "mixed", Medium: "mixed", Subjects: []string{"character", "landscape", "architecture", "animal", "object", "text"}, Composition: "collage"},
			[]string{"subjects"}},
	}
	for _, tc := range cases {
		got, n := NormalizeClassification(tc.in)
		if err := ValidateClassification(got); err != nil {
			t.Errorf("%s: result invalid: %v", tc.name, err)
		}
		if got.Domain != tc.want.Domain || got.Medium != tc.want.Medium || got.Composition != tc.want.Composition ||
			!slices.Equal(got.Subjects, tc.want.Subjects) {
			t.Errorf("%s: got %+v want %+v", tc.name, got, tc.want)
		}
		if !slices.Equal(n.Fields, tc.fields) {
			t.Errorf("%s: fields %v want %v", tc.name, n.Fields, tc.fields)
		}
		for _, f := range n.Fields {
			if _, ok := n.Raw[f]; !ok {
				t.Errorf("%s: raw value of %s missing", tc.name, f)
			}
		}
	}
	// Raw values are sanitized and bounded.
	long := strings.Repeat("x", 500)
	_, n := NormalizeClassification(Classification{Domain: "evil\x00\x1b[31m" + long, Medium: "3d", Composition: "manga",
		Subjects: slices.Repeat([]string{"human"}, 40)})
	raw := n.Raw["domain"].(string)
	if strings.ContainsAny(raw, "\x00\x1b") || utf8.RuneCountInString(raw) > MaxRawValueRunes {
		t.Fatalf("raw domain not sanitized: %q", raw)
	}
	if rs := n.Raw["subjects"].([]string); len(rs) != MaxRawSubjects || !n.RawSubjectsTruncated {
		t.Fatalf("raw subjects not bounded: %d", len(rs))
	}
	// Errors name the field, not the value.
	err := ValidateClassification(Classification{Domain: "acg", Medium: "oil painting by someone", Composition: "manga"})
	if err == nil || !strings.Contains(err.Error(), "medium") || strings.Contains(err.Error(), "oil") {
		t.Fatalf("error = %v", err)
	}
}
