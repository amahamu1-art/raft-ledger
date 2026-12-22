package server

import (
	"encoding/json"
	"io"
	"net"
	"net/http"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// startCluster starts n nodes in this process and returns their addresses.
func startCluster(t *testing.T, n int) (addrs map[int]string) {
	t.Helper()
	addrs = make(map[int]string)
	listeners := make(map[int]net.Listener)
	for id := 1; id <= n; id++ {
		l, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		listeners[id] = l
		addrs[id] = l.Addr().String()
	}
	dir := t.TempDir()
	for id := 1; id <= n; id++ {
		s, err := Start(Config{ID: id, Members: addrs, Listener: listeners[id], DataDir: filepath.Join(dir, "data")})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(s.Stop)
	}
	return addrs
}

// request sends one request without following redirects.
func request(t *testing.T, method, url, body string) (*http.Response, string) {
	t.Helper()
	req, err := http.NewRequest(method, url, strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	resp, err := http.DefaultTransport.RoundTrip(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	return resp, string(data)
}

// waitForLeader polls until every node names the same leader.
func waitForLeader(t *testing.T, addrs map[int]string) int {
	t.Helper()
	for deadline := time.Now().Add(30 * time.Second); time.Now().Before(deadline); time.Sleep(10 * time.Millisecond) {
		leaders := make(map[int]bool)
		for _, addr := range addrs {
			_, body := request(t, "GET", "http://"+addr+"/status", "")
			var st StatusReply
			if err := json.Unmarshal([]byte(body), &st); err != nil {
				t.Fatal(err)
			}
			leaders[st.Leader] = true
		}
		if len(leaders) == 1 && !leaders[0] {
			for id := range leaders {
				return id
			}
		}
	}
	t.Fatal("no leader in time")
	return 0
}

func TestHTTP(t *testing.T) {
	addrs := startCluster(t, 1)
	waitForLeader(t, addrs)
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
		{"no ID", "POST", "/accounts", `{}`, 400, `error`},
		{"fractional amount", "POST", "/transactions", strings.ReplaceAll(pay, "50", "0.5"), 400, `bad JSON`},
		{"unknown field", "POST", "/accounts", `{"id":"x","overdraft":true}`, 400, `bad JSON`},
		{"trailing data", "POST", "/accounts", `{"id":"x"}{"id":"y"}`, 400, `bad JSON`},
		{"balance", "GET", "/accounts/alice", ``, 200, `"balance":50`},
		{"unknown account", "GET", "/accounts/x", ``, 404, `error`},
		{"check", "GET", "/check", ``, 200, `"transactions":1`},
		{"status", "GET", "/status", ``, 200, `"customer_total":50`},
	}
	for _, s := range steps {
		resp, body := request(t, s.method, "http://"+addrs[1]+s.path, s.body)
		if resp.StatusCode != s.status || !strings.Contains(body, s.contains) {
			t.Errorf("%s: got %d %s; want %d containing %q", s.name, resp.StatusCode, body, s.status, s.contains)
		}
	}
}

func TestFollowerRedirectsToLeader(t *testing.T) {
	addrs := startCluster(t, 3)
	leader := waitForLeader(t, addrs)
	follower := leader%3 + 1
	for _, r := range []struct{ method, path, body string }{
		{"POST", "/accounts", `{"id":"alice"}`},
		{"GET", "/accounts/alice", ``}, // a follower may be behind, so it must not answer reads
	} {
		resp, body := request(t, r.method, "http://"+addrs[follower]+r.path, r.body)
		want := "http://" + addrs[leader] + r.path
		if resp.StatusCode != http.StatusTemporaryRedirect || resp.Header.Get("Location") != want || !strings.Contains(body, addrs[leader]) {
			t.Errorf("%s %s: %d, Location %q, %s; want a redirect to %s", r.method, r.path, resp.StatusCode, resp.Header.Get("Location"), body, want)
		}
	}
	// An ordinary HTTP client follows the redirect by itself.
	resp, err := http.Post("http://"+addrs[follower]+"/accounts", "application/json", strings.NewReader(`{"id":"alice"}`))
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusCreated {
		t.Errorf("following the redirect gave %d, want 201", resp.StatusCode)
	}
}
