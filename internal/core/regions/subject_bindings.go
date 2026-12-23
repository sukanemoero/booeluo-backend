package regions

import (
	"slices"
	"strings"

	"github.com/sukanemoero/booeluo-backend/internal/core/content"
	"github.com/sukanemoero/booeluo-backend/internal/core/provider"
)

const SubjectRegionBindingVersion = "subject-region-iou.v1"

// SubjectRegionBinding is a proposed geometric association, not an
// identity assertion or calibrated confidence. Keep both source IDs.
type SubjectRegionBinding struct {
	SubjectRef string  `json:"subject_ref"`
	RegionID   string  `json:"region_id"`
	SnapshotID string  `json:"snapshot_id"`
	IoU        float64 `json:"iou"`
	Method     string  `json:"method"`
}

// BindSubjects only compares boxes on the same verified whole derivative.
// A unique, mutually best compatible overlap is required, with a margin
// over the next best candidate. It never assigns a face to a whole body,
// mixes two observations, or forces an ambiguous association.
func BindSubjects(set Set, snapshotID string, source provider.SubjectSource) []SubjectRegionBinding {
	out := make([]SubjectRegionBinding, 0)
	t := set.InputTransform
	if !content.ValidUUID(snapshotID) || !content.ValidUUID(source.ObservationID) || !content.ValidUUID(source.InputArtifactID) || set.InputArtifactID != source.InputArtifactID || set.Synthetic || !set.Detected || t.Crop != nil || t.Validate() != nil || len(set.Regions) > MaxRegions {
		return out
	}
	a, err := provider.NormalizeSubjectAnalysis(source.Analysis)
	if err != nil {
		return out
	}
	scores := make([][]float64, len(a.Subjects))
	for i, s := range a.Subjects {
		scores[i] = make([]float64, len(set.Regions))
		if len(s.Box) != 4 {
			continue
		}
		const scale = provider.SubjectCoordinateScale
		// Convert normalized edges into source coordinates, rounding out.
		// int64 keeps the calculation safe on 32-bit hosts.
		x := int(int64(s.Box[0]) * int64(t.SourceWidth) / scale)
		y := int(int64(s.Box[1]) * int64(t.SourceHeight) / scale)
		right := int((int64(s.Box[2])*int64(t.SourceWidth) + scale - 1) / scale)
		bottom := int((int64(s.Box[3])*int64(t.SourceHeight) + scale - 1) / scale)
		box := content.Rect{X: x, Y: y, W: right - x, H: bottom - y}
		for j, r := range set.Regions {
			if r.Synthetic || !content.ValidUUID(r.ID) || r.Detection.Label != s.Kind {
				continue
			}
			scores[i][j] = boxIoU(box, r.Detection.Box)
		}
	}
	for i, s := range a.Subjects {
		j, best, second := uniqueBest(scores[i])
		if j < 0 || best < 0.5 || best-second < 0.1 {
			continue
		}
		col := make([]float64, len(scores))
		for k := range scores {
			col[k] = scores[k][j]
		}
		k, top, next := uniqueBest(col)
		if k != i || top-next < 0.1 {
			continue
		}
		out = append(out, SubjectRegionBinding{SubjectRef: provider.SubjectRef(source.ObservationID, s.ID), RegionID: set.Regions[j].ID, SnapshotID: snapshotID, IoU: best, Method: SubjectRegionBindingVersion})
	}
	slices.SortFunc(out, func(a, b SubjectRegionBinding) int { return strings.Compare(a.SubjectRef, b.SubjectRef) })
	return out
}

func uniqueBest(values []float64) (idx int, best, second float64) {
	idx = -1
	for i, v := range values {
		if v > best {
			idx, best, second = i, v, best
		} else if v > second {
			second = v
		}
	}
	return
}
func boxIoU(a, b content.Rect) float64 {
	if a.W <= 0 || a.H <= 0 || b.W <= 0 || b.H <= 0 {
		return 0
	}
	x := min(int64(a.X)+int64(a.W), int64(b.X)+int64(b.W)) - max(int64(a.X), int64(b.X))
	y := min(int64(a.Y)+int64(a.H), int64(b.Y)+int64(b.H)) - max(int64(a.Y), int64(b.Y))
	if x <= 0 || y <= 0 {
		return 0
	}
	overlap := float64(x) * float64(y)
	return overlap / (float64(a.W)*float64(a.H) + float64(b.W)*float64(b.H) - overlap)
}
