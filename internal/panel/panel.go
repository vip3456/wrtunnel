// Package panel serves the client-side local web console: a small
// read-only page that shows connection state, peer links, traffic
// counters and the recent event log. It is always bound to loopback
// by the caller.
package panel

import (
	"embed"
	"encoding/json"
	"net/http"
	"time"

	"wrtunnel/internal/tunnel"
)

//go:embed assets/panel.html
var assets embed.FS

// New returns a handler exposing the tunnel snapshot and recent events.
// snap is called on every request; events returns the current tail of
// the client log.
func New(snap func() tunnel.Snapshot, events func() []string) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/api/state", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json; charset=utf-8")
		w.Header().Set("Cache-Control", "no-store")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"state":  snap(),
			"events": events(),
			"time":   time.Now(),
		})
	})
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/" {
			http.NotFound(w, r)
			return
		}
		page, err := assets.ReadFile("assets/panel.html")
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		w.Header().Set("Cache-Control", "no-store")
		_, _ = w.Write(page)
	})
	return mux
}
