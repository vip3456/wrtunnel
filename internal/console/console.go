// Package console serves the embedded web console for the wrtunnel
// signaling server.
package console

import (
	"embed"
	"net/http"
	"time"
)

//go:embed assets/webui.html
var assets embed.FS

// Community is one row of the community overview.
type Community struct {
	ID         string `json:"id"`
	Clients    int    `json:"clients"`
	Persistent bool   `json:"persistent"`
	Key        string `json:"key,omitempty"`
}

// Client is one connected signaling client.
type Client struct {
	Community string    `json:"community"`
	ID        string    `json:"id"`
	Services  []string  `json:"services,omitempty"`
	Since     time.Time `json:"since"`
}

// Link is an active relay bridge.
type Link struct {
	A         string    `json:"a"`
	B         string    `json:"b"`
	Mode      string    `json:"mode"`
	BytesUp   uint64    `json:"bytesUp"`
	BytesDown uint64    `json:"bytesDown"`
	Since     time.Time `json:"since"`
}

// Event is a console log entry.
type Event struct {
	Time      time.Time `json:"time"`
	Kind      string    `json:"kind"`
	Community string    `json:"community,omitempty"`
	Client    string    `json:"client,omitempty"`
	A         string    `json:"a,omitempty"`
	B         string    `json:"b,omitempty"`
}

// Status is the /api/status payload.
type Status struct {
	Version     string        `json:"version"`
	Uptime      time.Duration `json:"uptime"`
	Listen      string        `json:"listen"`
	Communities []Community   `json:"communities"`
	Clients     []Client      `json:"clients"`
	Links       []Link        `json:"links"`
}

// Stats is implemented by the signaling server.
type Stats interface {
	Status() Status
	Events() []Event
}

// New returns an http.Handler serving the console UI. API routes are
// served by the signaler itself; this handler only serves the page.
func New(stats Stats, token string) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/" && r.URL.Path != "/index.html" {
			http.NotFound(w, r)
			return
		}
		b, err := assets.ReadFile("assets/webui.html")
		if err != nil {
			http.Error(w, "console assets missing", http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		w.Header().Set("Cache-Control", "no-store")
		_, _ = w.Write(b)
	})
}
