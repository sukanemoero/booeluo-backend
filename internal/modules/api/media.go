package api

// S7a authorized media: Booru post media, asset media (stored original,
// sample derivative, Booru preview) and region crops. Rules:
//   - authorization is checked on every request (also for 304s);
//   - staged uploads are never served: only verified stored originals,
//     derivatives produced from them in the isolated decoder, and the
//     Booru's own files of the bound post;
//   - quarantined assets are refused to everyone, administrators included;
//   - responses are private, no-cache with a strong ETag (browsers
//     revalidate; no shared cache may keep them), Vary on the credentials;
//   - the content type is sniffed and must be an image type; nothing is
//     served inline as another type;
//   - no path, URL or upstream detail is ever exposed.

import (
	"bufio"
	"context"
	"errors"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/sukanemoero/booeluo-backend/internal/core/booru"
	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
	"github.com/sukanemoero/booeluo-backend/internal/core/knowledge"
	"github.com/sukanemoero/booeluo-backend/internal/core/views"
)

// ArtifactRef and AssetMediaSource are the media read models.
type (
	ArtifactRef      = views.ArtifactRef
	AssetMediaSource = views.AssetMediaSource
)

// AssetMediaStore resolves media sources under the caller's scope
// (postgres.MediaStore). An asset or region the viewer may not read is
// jobs.ErrNotFound.
type AssetMediaStore interface {
	AssetMedia(ctx context.Context, v knowledge.Viewer, assetID string) (AssetMediaSource, error)
	// RegionCrop returns the crop artifact of a committed region and
	// whether its asset is quarantined.
	RegionCrop(ctx context.Context, v knowledge.Viewer, regionID string) (ArtifactRef, bool, error)
}

// ArtifactReader reads artifact bytes and verifies their digest
// (artifactfs.Store).
type ArtifactReader interface {
	Read(ref string, max int64) ([]byte, error)
}

// mediaTimeout bounds one media response (upstream read and client
// write).
const mediaTimeout = 2 * time.Minute

var imageExt = map[string]string{"image/jpeg": "jpg", "image/png": "png", "image/gif": "gif", "image/webp": "webp"}

func etagMatch(r *http.Request, etag string) bool {
	for _, v := range strings.Split(r.Header.Get("If-None-Match"), ",") {
		if v = strings.TrimSpace(v); v == etag || v == "*" {
			return true
		}
	}
	return false
}

// serveMedia writes an authorized image body. open is called only when the
// client does not already hold the current version.
func (s *Server) serveMedia(w http.ResponseWriter, r *http.Request, etag, name string, open func(context.Context) (io.ReadCloser, error)) {
	h := w.Header()
	h.Set("Cache-Control", "private, no-cache")
	h.Set("Vary", "Cookie, Authorization")
	h.Set("ETag", etag)
	if etagMatch(r, etag) {
		w.WriteHeader(http.StatusNotModified)
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), mediaTimeout)
	defer cancel()
	_ = http.NewResponseController(w).SetWriteDeadline(time.Now().Add(mediaTimeout))
	rc, err := open(ctx)
	if err != nil {
		h.Del("ETag")
		h.Del("Cache-Control")
		if errors.Is(err, booru.ErrNotFound) || errors.Is(err, jobs.ErrNotFound) {
			s.writeError(w, r, errMediaUnavailable)
			return
		}
		s.booruError(w, r, "open media", err)
		return
	}
	defer rc.Close()
	br := bufio.NewReaderSize(rc, 512)
	head, _ := br.Peek(512)
	ct := http.DetectContentType(head)
	ext, ok := imageExt[ct]
	if !ok {
		h.Del("ETag")
		h.Del("Cache-Control")
		s.log.Warn("media is not an image", "request_id", requestID(r.Context()), "sniffed", ct)
		s.writeError(w, r, newError(http.StatusBadGateway, "media_unsupported_type", "the stored media is not a supported image type"))
		return
	}
	h.Set("Content-Type", ct)
	h.Set("Content-Disposition", `inline; filename="`+name+"."+ext+`"`)
	h.Set("X-Content-Type-Options", "nosniff")
	w.WriteHeader(http.StatusOK)
	if r.Method == http.MethodHead {
		return
	}
	if _, err := io.Copy(w, br); err != nil {
		s.log.Warn("media stream interrupted", "request_id", requestID(r.Context()), "error", err)
	}
}

func bytesBody(b []byte) io.ReadCloser { return io.NopCloser(strings.NewReader(string(b))) }

// --- /v1/booru/posts/{post_id}/media/{variant} ------------------------------------------------

func (s *Server) booruPostMedia(w http.ResponseWriter, r *http.Request, p *principal) {
	if s.st.Booru == nil {
		s.writeError(w, r, errBooruNotEnabled)
		return
	}
	id, ok := postIDParam(r, "post_id")
	v := booru.MediaVariant(r.PathValue("variant"))
	if !ok || !v.Valid() {
		s.writeError(w, r, errMediaUnavailable)
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), s.opts.RequestTimeout)
	bp, _, err := s.st.Booru.GetPost(ctx, id)
	if err != nil {
		cancel()
		s.booruError(w, r, "read post", err)
		return
	}
	links, err := s.postLinks(ctx, p, []int64{id})
	cancel()
	if err != nil {
		s.storeError(w, r, "booru links", err)
		return
	}
	if l, ok := links[id]; ok && l.Quarantined {
		s.writeError(w, r, errQuarantined)
		return
	}
	if bp.Status == booru.PostDeleted {
		s.writeError(w, r, errMediaUnavailable)
		return
	}
	etag := `"b-` + bp.MD5 + "-" + string(v) + `"`
	s.serveMedia(w, r, etag, "post-"+strconv.FormatInt(id, 10)+"-"+string(v), func(ctx context.Context) (io.ReadCloser, error) {
		return s.st.Booru.OpenMedia(ctx, bp, v)
	})
}

// --- /v1/assets/{id}/media/{variant} -----------------------------------------------------------

func (s *Server) assetMedia(w http.ResponseWriter, r *http.Request, p *principal) {
	if s.st.Media == nil {
		s.writeError(w, r, errNotEnabled)
		return
	}
	id := strings.ToLower(r.PathValue("id"))
	v := booru.MediaVariant(r.PathValue("variant"))
	if !uuidRe.MatchString(id) || !v.Valid() {
		s.writeError(w, r, errNotFound)
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), s.opts.RequestTimeout)
	src, err := s.st.Media.AssetMedia(ctx, viewer(p), id)
	cancel()
	if err != nil {
		if errors.Is(err, jobs.ErrNotFound) {
			s.writeError(w, r, errNotFound)
			return
		}
		s.storeError(w, r, "asset media", err)
		return
	}
	if src.Quarantined {
		s.writeError(w, r, errQuarantined)
		return
	}
	name := "asset-" + src.AssetID[:8] + "-r" + strconv.Itoa(src.Revision) + "-" + string(v)
	switch v {
	case booru.MediaSample:
		if src.Sample == nil || s.st.Artifacts == nil {
			s.writeError(w, r, errMediaUnavailable)
			return
		}
		a := *src.Sample
		s.serveMedia(w, r, `"a-`+a.SHA256+`"`, name, func(context.Context) (io.ReadCloser, error) {
			return s.readArtifact(a)
		})
	default:
		if src.StorageState != "stored" || src.PostID <= 0 || s.st.Booru == nil ||
			src.Instance != string(s.st.Booru.Instance()) {
			s.writeError(w, r, errMediaUnavailable)
			return
		}
		ctx, cancel := context.WithTimeout(r.Context(), s.opts.RequestTimeout)
		bp, _, err := s.st.Booru.GetPost(ctx, src.PostID)
		cancel()
		if err != nil {
			s.booruError(w, r, "read post", err)
			return
		}
		if bp.Status == booru.PostDeleted {
			s.writeError(w, r, errMediaUnavailable)
			return
		}
		if v == booru.MediaOriginal && src.BooruMD5 != "" && bp.MD5 != src.BooruMD5 {
			// The post no longer holds the verified stored content.
			s.writeError(w, r, newError(http.StatusConflict, "content_changed",
				"the Booru post no longer matches the verified stored original"))
			return
		}
		etag := `"s-` + src.StoredSHA256 + "-" + string(v) + `"`
		if v == booru.MediaPreview {
			etag = `"b-` + bp.MD5 + "-preview" + `"`
		}
		s.serveMedia(w, r, etag, name, func(ctx context.Context) (io.ReadCloser, error) {
			return s.st.Booru.OpenMedia(ctx, bp, v)
		})
	}
}

func (s *Server) readArtifact(a ArtifactRef) (io.ReadCloser, error) {
	max := s.opts.MediaMaxBytes
	if max <= 0 {
		max = 64 << 20
	}
	if a.Size > max {
		return nil, jobs.ErrNotFound
	}
	b, err := s.st.Artifacts.Read(a.StorageRef, max)
	if err != nil {
		return nil, err
	}
	return bytesBody(b), nil
}

// --- /v1/regions/{id}/crop ------------------------------------------------------------------------

func (s *Server) regionCrop(w http.ResponseWriter, r *http.Request, p *principal) {
	if s.st.Media == nil || s.st.Artifacts == nil {
		s.writeError(w, r, errNotEnabled)
		return
	}
	id := strings.ToLower(r.PathValue("id"))
	if !uuidRe.MatchString(id) {
		s.writeError(w, r, errNotFound)
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), s.opts.RequestTimeout)
	a, quarantined, err := s.st.Media.RegionCrop(ctx, viewer(p), id)
	cancel()
	if err != nil {
		if errors.Is(err, jobs.ErrNotFound) {
			s.writeError(w, r, errNotFound)
			return
		}
		s.storeError(w, r, "region crop", err)
		return
	}
	if quarantined {
		s.writeError(w, r, errQuarantined)
		return
	}
	s.serveMedia(w, r, `"a-`+a.SHA256+`"`, "region-"+id[:8], func(context.Context) (io.ReadCloser, error) {
		return s.readArtifact(a)
	})
}

var mediaRouteTable = []routeSpec{
	{http.MethodGet, "/v1/assets/{id}/media/{variant}", authClient, true, (*Server).assetMedia},
	{http.MethodGet, "/v1/regions/{id}/crop", authClient, true, (*Server).regionCrop},
}
