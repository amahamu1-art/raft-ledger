package main

import (
	"bufio"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"raft-ledger/internal/localcluster"
)

func TestDashboard(t *testing.T) {
	cluster, err := localcluster.Start(nodeCount, t.TempDir(), 0)
	if err != nil {
		t.Fatal(err)
	}
	defer cluster.Stop()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	d := newDashboard(cluster)
	go d.watch(ctx)
	go generateLoad(ctx, cluster, d.countTransfer)
	web := httptest.NewServer(d.handler())
	defer web.Close()

	// Watch the same stream as the page.
	req, _ := http.NewRequestWithContext(ctx, "GET", web.URL+"/events", nil)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	lines := bufio.NewScanner(resp.Body)
	lines.Buffer(nil, 1<<20)
	waitFor := func(what string, condition func(snapshot) bool) snapshot {
		t.Helper()
		for lines.Scan() {
			data, ok := strings.CutPrefix(lines.Text(), "data: ")
			if !ok {
				continue
			}
			var s snapshot
			if err := json.Unmarshal([]byte(data), &s); err != nil {
				t.Fatal(err)
			}
			if s.Transfers > 0 && s.Total != s.Expected {
				t.Fatalf("total is %d, want %d", s.Total, s.Expected)
			}
			if condition(s) {
				return s
			}
		}
		t.Fatalf("stream ended while waiting for %s", what)
		return snapshot{}
	}
	post := func(path string, want int) {
		t.Helper()
		resp, err := http.Post(web.URL+path, "", nil)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		if resp.StatusCode != want {
			t.Fatalf("POST %s = %d, want %d", path, resp.StatusCode, want)
		}
	}
	id := func(n int) string { return string(rune('0' + n)) }

	s := waitFor("transfers", func(s snapshot) bool { return s.Transfers > 20 && s.Leader != 0 })
	killed := s.Leader
	post("/nodes/"+id(killed)+"/kill", http.StatusNoContent)
	s = waitFor("a new leader", func(s snapshot) bool { return s.Leader != killed })
	done := s.Transfers
	waitFor("writes to resume", func(s snapshot) bool { return s.Transfers > done+20 })
	post("/nodes/"+id(killed)+"/restart", http.StatusNoContent)
	waitFor("the node to return", func(s snapshot) bool { return s.Nodes[killed-1].Up && s.Nodes[killed-1].Leader == s.Leader })

	old := s.Leader
	post("/partition", http.StatusNoContent)
	s = waitFor("a leader on the larger side", func(s snapshot) bool { return s.Leader != old && !s.Nodes[s.Leader-1].CutOff })
	done = s.Transfers
	waitFor("writes to resume", func(s snapshot) bool { return s.Transfers > done+20 })
	post("/heal", http.StatusNoContent)
	waitFor("everyone to agree", func(s snapshot) bool {
		for _, n := range s.Nodes {
			if n.Leader != s.Leader || n.CutOff {
				return false
			}
		}
		return true
	})
	post("/nodes/9/kill", http.StatusNotFound)
}

func TestOtherWebsitesCannotPressButtons(t *testing.T) {
	h := newDashboard(nil).handler()
	for name, change := range map[string]func(*http.Request){
		"cross-origin request": func(r *http.Request) { r.Header.Set("Sec-Fetch-Site", "cross-site") },
		"foreign host name":    func(r *http.Request) { r.Host = "evil.example:8080" },
	} {
		r := httptest.NewRequest("POST", "http://127.0.0.1:8080/heal", nil)
		change(r)
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		if w.Code != http.StatusForbidden {
			t.Errorf("%s: status %d, want 403", name, w.Code)
		}
	}
}
