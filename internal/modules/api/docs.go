package api

import (
	"embed"
	"io"
	"net/http"
	"strings"

	openapispec "github.com/sukanemoero/booeluo-backend/api"
)

// DocsOptions controls only the embedded documentation client. It does not
// change permissions, validation, or the availability of business routes.
type DocsOptions struct {
	Enabled  bool
	TryItOut bool
}

//go:embed swagger/swagger-ui-bundle.js swagger/swagger-ui.css swagger/index.html swagger/initializer.js
var swaggerFiles embed.FS

func isDocsPath(path string) bool {
	return path == "/docs" || strings.HasPrefix(path, "/docs/") ||
		path == "/openapi.yaml" || strings.HasPrefix(path, "/openapi.yaml/")
}

// serveDocs intercepts the reserved namespace even when disabled, before
// the SPA fallback. Only exact allowlisted embedded files can be read.
func (s *Server) serveDocs(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("Cross-Origin-Resource-Policy", "same-origin")
	level := authNone
	if s.opts.Docs.Enabled {
		level = authAdmin
	}
	s.wrap(routeSpec{pattern: "documentation", auth: level, h: func(s *Server, w http.ResponseWriter, r *http.Request, _ *principal) {
		h := w.Header()
		h.Set("Cache-Control", "no-store")
		h.Del("Access-Control-Allow-Origin")
		h.Del("Access-Control-Allow-Credentials")
		h.Del("Access-Control-Expose-Headers")
		h.Set("Cross-Origin-Resource-Policy", "same-origin")
		h.Set("Content-Security-Policy", "default-src 'none'; script-src 'self'; style-src 'self' 'unsafe-inline'; img-src 'self' data: blob:; font-src 'self' data:; connect-src 'self'; frame-ancestors 'none'; base-uri 'none'; form-action 'none'")
		if !s.opts.Docs.Enabled {
			s.writeError(w, r, errRouteNotFound)
			return
		}
		if r.Method != http.MethodGet && r.Method != http.MethodHead {
			h.Set("Allow", "GET, HEAD")
			s.writeError(w, r, errMethodNotAllowed)
			return
		}
		if r.URL.RawQuery != "" {
			s.writeError(w, r, badRequest("invalid_query", "documentation does not accept query overrides"))
			return
		}
		var data string
		var mime string
		switch r.URL.Path {
		case "/docs":
			http.Redirect(w, r, "/docs/", http.StatusTemporaryRedirect)
			return
		case "/openapi.yaml":
			data, mime = openapispec.Document(), "application/yaml; charset=utf-8"
		case "/docs/config.js":
			data, mime = "window.booeluoDocsTryItOut = false;\n", "application/javascript; charset=utf-8"
			if s.opts.Docs.TryItOut {
				data = "window.booeluoDocsTryItOut = true;\n"
			}
		default:
			var name string
			switch r.URL.Path {
			case "/docs/":
				name, mime = "index.html", "text/html; charset=utf-8"
			case "/docs/swagger-ui-bundle.js":
				name, mime = "swagger-ui-bundle.js", "application/javascript; charset=utf-8"
			case "/docs/swagger-ui.css":
				name, mime = "swagger-ui.css", "text/css; charset=utf-8"
			case "/docs/initializer.js":
				name, mime = "initializer.js", "application/javascript; charset=utf-8"
			default:
				s.writeError(w, r, errRouteNotFound)
				return
			}
			b, err := swaggerFiles.ReadFile("swagger/" + name)
			if err != nil {
				s.writeError(w, r, errInternal)
				return
			}
			data = string(b)
		}
		h.Set("Content-Type", mime)
		w.WriteHeader(http.StatusOK)
		if r.Method != http.MethodHead {
			_, _ = io.WriteString(w, data)
		}
	}}).ServeHTTP(w, r)
}
