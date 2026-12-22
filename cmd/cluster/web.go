package main

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"strconv"
	"time"

	"raft-ledger/internal/dashboard"
	"raft-ledger/internal/localcluster"
)

// shown makes a local cluster fit the dashboard.
type shown struct{ *localcluster.Cluster }

func (s shown) Nodes() []dashboard.Node {
	var nodes []dashboard.Node
	for _, n := range s.Status() {
		nodes = append(nodes, dashboard.Node{
			ID: n.ID, Up: n.Up, CutOff: n.CutOff,
			Role: string(n.Role), Term: n.Term, Leader: n.Leader,
			CommitIndex: n.CommitIndex, Applied: n.Applied, CustomerTotal: n.CustomerTotal,
		})
	}
	return nodes
}

func newDashboard(c *localcluster.Cluster) *dashboard.Dashboard {
	return dashboard.New(shown{c}, customers*startBalance, time.Now)
}

// watch takes samples until ctx ends.
func watch(ctx context.Context, d *dashboard.Dashboard) {
	ticker := time.NewTicker(dashboard.SampleInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			d.Sample()
		}
	}
}

func handler(d *dashboard.Dashboard) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /{$}", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		w.Write(dashboard.Page)
	})
	mux.HandleFunc("GET /events", func(w http.ResponseWriter, r *http.Request) { stream(d, w, r) })
	nodeAction := func(f func(id int) error) http.HandlerFunc {
		return action(func(r *http.Request) error {
			id, err := strconv.Atoi(r.PathValue("id"))
			if err != nil {
				return dashboard.ErrNoSuchNode
			}
			return f(id)
		})
	}
	mux.HandleFunc("POST /nodes/{id}/kill", nodeAction(d.Kill))
	mux.HandleFunc("POST /nodes/{id}/restart", nodeAction(d.Restart))
	mux.HandleFunc("POST /partition", action(func(*http.Request) error { return d.CutOffLeader() }))
	mux.HandleFunc("POST /heal", action(func(*http.Request) error { d.Heal(); return nil }))
	// Any website open in the same browser could try to press these buttons.
	return localOnly(http.NewCrossOriginProtection().Handler(mux))
}

func action(f func(*http.Request) error) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		err := f(r)
		switch {
		case err == nil:
			w.WriteHeader(http.StatusNoContent)
		case errors.Is(err, dashboard.ErrNoSuchNode):
			http.Error(w, err.Error(), http.StatusNotFound)
		case errors.Is(err, dashboard.ErrNoLeader):
			http.Error(w, err.Error(), http.StatusConflict)
		default:
			http.Error(w, err.Error(), http.StatusInternalServerError)
		}
	}
}

// localOnly refuses requests that reached this server under another name, which
// is how a website could get around the browser's same-origin rule.
func localOnly(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		host, _, err := net.SplitHostPort(r.Host)
		if err != nil {
			host = r.Host
		}
		if host != "localhost" && host != "127.0.0.1" {
			http.Error(w, "only for localhost", http.StatusForbidden)
			return
		}
		next.ServeHTTP(w, r)
	})
}

// stream sends snapshots as server-sent events until the page is closed.
func stream(d *dashboard.Dashboard, w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-store")
	out := http.NewResponseController(w)
	ticker := time.NewTicker(dashboard.SampleInterval)
	defer ticker.Stop()
	for {
		data, err := d.JSON()
		if err != nil {
			return
		}
		if _, err := fmt.Fprintf(w, "data: %s\n\n", data); err != nil {
			return
		}
		if err := out.Flush(); err != nil {
			return
		}
		select {
		case <-ticker.C:
		case <-r.Context().Done():
			return
		}
	}
}
