package main

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"raft-ledger/internal/simdisk"
	"raft-ledger/store"
)

func TestHTTP(t *testing.T) {
	h := newTestHandler(t)
	const pay = `{"id":"p1","entries":[{"account":"bank","side":"debit","amount":50},{"account":"alice","side":"credit","amount":50}]}`
	steps := []struct {
		name, method, path, body string
		status                   int
		contains                 string
	}{
		{"create bank", "POST", "/accounts", `{"id":"bank","allow_overdraft":true}`, 201, `"replayed":false`},
		{"create alice", "POST", "/accounts", `{"id":"alice"}`, 201, ``},
		{"create alice again", "POST", "/accounts", `{"id":"alice"}`, 200, `"replayed":true`},
		{"pay", "POST", "/transactions", pay, 201, `"replayed":false`},
		{"retry", "POST", "/transactions", pay, 200, `"replayed":true`},
		{"same ID, new amount", "POST", "/transactions", strings.ReplaceAll(pay, "50", "51"), 409, `error`},
		{"overdraft", "POST", "/transactions", `{"id":"p2","entries":[{"account":"alice","side":"debit","amount":51},{"account":"bank","side":"credit","amount":51}]}`, 422, `insufficient`},
		{"fractional amount", "POST", "/transactions", strings.ReplaceAll(pay, "50", "0.5"), 400, `bad JSON`},
		{"unknown field", "POST", "/accounts", `{"id":"x","overdraft":true}`, 400, `bad JSON`},
		{"trailing data", "POST", "/accounts", `{"id":"x"}{"id":"y"}`, 400, `bad JSON`},
		{"balance", "GET", "/accounts/alice", ``, 200, `"balance":50`},
		{"unknown account", "GET", "/accounts/x", ``, 404, `error`},
		{"check", "GET", "/check", ``, 200, `"transactions":1`},
	}
	for _, s := range steps {
		w := httptest.NewRecorder()
		h.ServeHTTP(w, httptest.NewRequest(s.method, s.path, strings.NewReader(s.body)))
		if w.Code != s.status || !strings.Contains(w.Body.String(), s.contains) {
			t.Errorf("%s: got %d %s; want %d containing %q", s.name, w.Code, w.Body, s.status, s.contains)
		}
	}
}

func newTestHandler(t *testing.T) http.Handler {
	s, err := store.Open(simdisk.New(), "data/log")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })
	return (&server{store: s}).handler()
}
