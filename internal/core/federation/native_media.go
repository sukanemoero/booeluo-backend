package federation

import (
    "encoding/hex"
    "errors"
    "strings"
    "time"

    "github.com/sukanemoero/booeluo-backend/internal/core/jobs"
)

// NativeMediaSource is a descriptor from the configured, authenticated Core
// authority, never from a browser. It does not grant asynchronous media reads.
type NativeMediaSource struct {
    SchemaVersion int `json:"schema_version"`
    PostID int64 `json:"post_id"`
    IngestionID string `json:"ingestion_id"`
    MediaRevision int `json:"media_revision"`
    SHA256 string `json:"sha256"`
    MD5 string `json:"md5"`
    FileSize int64 `json:"file_size"`
    ContentType string `json:"content_type"`
    VerifiedAt time.Time `json:"verified_at"`
}

const MaxNativeMediaBytes = 16 << 20

// ErrNativeMediaUnlinked means the verified source has no mapping. It is
// deliberately distinct from a hidden, invalidated or conflicting link.
var ErrNativeMediaUnlinked = errors.New("native media source has no asset link")

func (s NativeMediaSource) Validate() error {
    if s.SchemaVersion!=1 || s.PostID<1 || !jobs.ValidTraceID(s.IngestionID) || s.IngestionID=="00000000-0000-0000-0000-000000000000" ||
        s.MediaRevision!=1 || s.FileSize<1 || s.FileSize>MaxNativeMediaBytes || s.VerifiedAt.IsZero() ||
        !nativeDigest(s.SHA256,32) || !nativeDigest(s.MD5,16) {
        return errors.New("invalid native media source descriptor")
    }
    switch s.ContentType {
    case "image/png","image/jpeg","image/gif","image/webp":
        return nil
    }
    return errors.New("unsupported native media content type")
}

func nativeDigest(value string,size int)bool {
    if len(value)!=size*2 || value!=strings.ToLower(value){return false}
    raw,err:=hex.DecodeString(value)
    if err!=nil{return false}
    for _,b:=range raw{if b!=0{return true}}
    return false
}

// Same compares the complete immutable identity (time zones are presentation).
func(s NativeMediaSource)Same(other NativeMediaSource)bool{
    return s.SchemaVersion==other.SchemaVersion && s.PostID==other.PostID && s.IngestionID==other.IngestionID &&
        s.MediaRevision==other.MediaRevision && s.SHA256==other.SHA256 && s.MD5==other.MD5 &&
        s.FileSize==other.FileSize && s.ContentType==other.ContentType && s.VerifiedAt.Equal(other.VerifiedAt)
}

// NativeMediaLink is identity-only. It cannot be mistaken for a storage
// verification receipt or the result of a provider admission.
type NativeMediaLink struct {
    AssetID string `json:"asset_id,omitempty"`
    AssetRevision int `json:"asset_revision,omitempty"`
    Generation int64 `json:"generation,omitempty"`
    Source NativeMediaSource `json:"source"`
    State string `json:"state"`
    AnalysisReady bool `json:"analysis_ready"`
    Reason string `json:"reason"`
}
