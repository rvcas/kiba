// Package ui embeds the compiled Vite+ React observability dashboard into kiba-gateway.
package ui

import (
	"embed"
	"io/fs"
	"net/http"
	"path"
	"strings"
)

//go:embed all:dist
var distFS embed.FS

const fallbackHTML = `<!doctype html>
<html lang="en">
<head><meta charset="utf-8"><title>Kiba Gateway</title></head>
<body style="font-family:ui-monospace,monospace;background:#11161d;color:#e6edf3;padding:3rem;line-height:1.6">
  <h1 style="color:#25d396;margin-top:0">Kiba Gateway</h1>
  <p>The embedded Web UI bundle has not been compiled yet.</p>
  <p>Run <code>just ui-build</code> (or <code>just build</code>) and restart <code>kiba-gateway</code>.</p>
</body>
</html>`

// Handler serves the embedded SPA at GET / with immutable caching for hashed /assets/* files.
func Handler() http.Handler {
	sub, err := fs.Sub(distFS, "dist")
	if err != nil {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if isAPIRoute(r.URL.Path) {
				writeNotFoundJSON(w)
				return
			}
			serveFallback(w)
		})
	}

	indexBytes, hasIndex := readEmbeddedFile(sub, "index.html")
	fileServer := http.FileServer(http.FS(sub))

	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		clean := strings.TrimPrefix(path.Clean(r.URL.Path), "/")
		if isAPIRoute(r.URL.Path) {
			writeNotFoundJSON(w)
			return
		}
		if hasDotSegment(clean) {
			http.NotFound(w, r)
			return
		}
		if !hasIndex {
			if strings.HasPrefix(clean, "assets/") {
				http.NotFound(w, r)
				return
			}
			serveFallback(w)
			return
		}

		if clean == "" || clean == "." || clean == "index.html" {
			serveIndex(w, indexBytes)
			return
		}

		if f, openErr := sub.Open(clean); openErr == nil {
			stat, statErr := f.Stat()
			_ = f.Close()
			if statErr == nil && !stat.IsDir() {
				if strings.HasPrefix(clean, "assets/") {
					w.Header().Set("Cache-Control", "public, max-age=31536000, immutable")
				}
				fileServer.ServeHTTP(w, r)
				return
			}
		}

		if strings.HasPrefix(clean, "assets/") {
			http.NotFound(w, r)
			return
		}

		// SPA client-side route fallback.
		serveIndex(w, indexBytes)
	})
}

func isAPIRoute(p string) bool {
	return p == "/v1" || strings.HasPrefix(p, "/v1/")
}

func hasDotSegment(clean string) bool {
	for _, seg := range strings.Split(clean, "/") {
		if strings.HasPrefix(seg, ".") && seg != "." {
			return true
		}
	}
	return false
}

func writeNotFoundJSON(w http.ResponseWriter) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusNotFound)
	_, _ = w.Write([]byte(`{"error":"not found"}`))
}

func serveFallback(w http.ResponseWriter) {
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.Header().Set("Cache-Control", "no-cache")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte(fallbackHTML))
}

func readEmbeddedFile(fsys fs.FS, name string) ([]byte, bool) {
	b, err := fs.ReadFile(fsys, name)
	if err != nil || len(b) == 0 {
		return nil, false
	}
	return b, true
}

func serveIndex(w http.ResponseWriter, indexBytes []byte) {
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.Header().Set("Cache-Control", "no-cache")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(indexBytes)
}
