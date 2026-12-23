package api

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"

	"github.com/sukanemoero/booeluo-backend/internal/core/knowledge"
	"github.com/sukanemoero/booeluo-backend/internal/modules/writeback"
)

type settingsWriter interface {
	SetEnabled(context.Context, bool, string) (writeback.Settings, error)
}
type explicitRebuilder interface {
	RebuildSnapshotWithWriteback(context.Context, knowledge.Viewer, string, int, *knowledge.WritebackIntent) (knowledge.RebuildResult, error)
}

// Reject duplicates as well as null/unknown/wrong-type fields, rather than
// silently treating the last duplicate enabled key as authorization.
type writebackSettingsBody struct{ Enabled bool }

func (b *writebackSettingsBody) UnmarshalJSON(raw []byte) error {
	d := json.NewDecoder(bytes.NewReader(raw))
	t, err := d.Token()
	if err != nil || t != json.Delim('{') {
		return fmt.Errorf("settings must be an object")
	}
	seen := false
	for d.More() {
		k, err := d.Token()
		if err != nil {
			return err
		}
		if k != "enabled" || seen {
			return fmt.Errorf("exactly one enabled field is required")
		}
		var value json.RawMessage
		if err := d.Decode(&value); err != nil {
			return err
		}
		if string(value) != "true" && string(value) != "false" {
			return fmt.Errorf("enabled must be boolean")
		}
		b.Enabled = string(value) == "true"
		seen = true
	}
	if !seen {
		return fmt.Errorf("enabled is required")
	}
	if _, err := d.Token(); err != nil {
		return err
	}
	if _, err := d.Token(); err != io.EOF {
		return fmt.Errorf("trailing data")
	}
	return nil
}
func (s *Server) updateWritebackSettings(w http.ResponseWriter, r *http.Request, p *principal) {
	if !s.writebackOn(w, r) {
		return
	}
	service, ok := s.st.Writeback.(settingsWriter)
	if !ok {
		s.writeError(w, r, errWritebackNotEnabled)
		return
	}
	var body writebackSettingsBody
	if e := s.decodeJSON(w, r, &body); e != nil {
		s.writeError(w, r, e)
		return
	}
	settings, err := service.SetEnabled(r.Context(), body.Enabled, p.name)
	if err != nil {
		s.writebackError(w, r, "writeback settings", err)
		return
	}
	// Return the committed value without any upstream network call.
	s.writeJSON(w, r, http.StatusOK, settings)
}
func parseWriteback(q map[string][]string) (bool, *apiError) {
	values, ok := q["writeback"]
	if !ok {
		return false, nil
	}
	if len(values) != 1 || (values[0] != "true" && values[0] != "false") {
		return false, badRequest("invalid_parameter", "writeback must be a single true or false")
	}
	return values[0] == "false", nil
}
