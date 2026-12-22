package main

import (
	"bufio"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

// startServer runs the real binary and waits until it is listening.
func startServer(t *testing.T, binary, dataDir string) (url string, kill func()) {
	t.Helper()
	cmd := exec.Command(binary, "-addr", "127.0.0.1:0", "-data", dataDir)
	stderr, err := cmd.StderrPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	kill = sync.OnceFunc(func() {
		cmd.Process.Kill() // SIGKILL: the process gets no chance to clean up
		cmd.Wait()
	})
	t.Cleanup(kill)

	address := make(chan string, 1)
	go func() {
		defer close(address)
		var output strings.Builder
		for lines := bufio.NewScanner(stderr); lines.Scan(); {
			fmt.Fprintln(&output, lines.Text())
			if _, addr, ok := strings.Cut(lines.Text(), "listening on "); ok {
				address <- addr
				io.Copy(io.Discard, stderr)
				return
			}
		}
		t.Logf("server output:\n%s", output.String())
	}()
	select {
	case addr, ok := <-address:
		if !ok {
			t.Fatal("server exited before listening")
		}
		return "http://" + addr, kill
	case <-time.After(30 * time.Second):
		t.Fatal("server did not start in time")
	}
	return "", nil
}

type reply struct {
	Replayed bool
	Balance  int64
}

func call(client *http.Client, method, url, body string) (int, reply, error) {
	req, err := http.NewRequest(method, url, strings.NewReader(body))
	if err != nil {
		return 0, reply{}, err
	}
	resp, err := client.Do(req)
	if err != nil {
		return 0, reply{}, err
	}
	defer resp.Body.Close()
	var r reply
	err = json.NewDecoder(resp.Body).Decode(&r)
	return resp.StatusCode, r, err
}

func TestSIGKILLLosesNoAcknowledgedTransaction(t *testing.T) {
	const (
		rounds       = 3
		clients      = 8
		acksPerRound = 100
	)
	binary := filepath.Join(t.TempDir(), "ledgerd")
	if out, err := exec.Command("go", "build", "-o", binary, ".").CombinedOutput(); err != nil {
		t.Fatalf("build: %v\n%s", err, out)
	}
	dataDir := filepath.Join(t.TempDir(), "data")
	client := &http.Client{
		Timeout:   30 * time.Second,
		Transport: &http.Transport{MaxIdleConnsPerHost: clients},
	}
	deposit := func(id string) string {
		return fmt.Sprintf(`{"id":%q,"entries":[{"account":"bank","side":"debit","amount":1},{"account":"alice","side":"credit","amount":1}]}`, id)
	}

	url, kill := startServer(t, binary, dataDir)
	for _, body := range []string{`{"id":"bank","allow_overdraft":true}`, `{"id":"alice"}`} {
		if status, _, err := call(client, "POST", url+"/accounts", body); status != 201 {
			t.Fatalf("create account: %d, %v", status, err)
		}
	}

	var sent, acked []string
	for round := range rounds {
		// Clients keep writing until the server dies under them.
		var mu sync.Mutex
		var wg sync.WaitGroup
		enough := make(chan struct{})
		target := len(acked) + acksPerRound
		for c := range clients {
			wg.Go(func() {
				for i := 0; ; i++ {
					id := fmt.Sprintf("r%d-c%d-%d", round, c, i)
					mu.Lock()
					sent = append(sent, id)
					mu.Unlock()
					status, _, err := call(client, "POST", url+"/transactions", deposit(id))
					if err != nil {
						return
					}
					if status != 201 {
						t.Errorf("deposit %s: status %d", id, status)
						return
					}
					mu.Lock()
					acked = append(acked, id)
					if len(acked) == target {
						close(enough)
					}
					mu.Unlock()
				}
			})
		}
		select {
		case <-enough:
		case <-time.After(60 * time.Second):
			t.Error("too few acknowledgements in time")
		}
		kill()
		wg.Wait()
		if t.Failed() {
			return
		}

		url, kill = startServer(t, binary, dataDir)
		_, alice, err := call(client, "GET", url+"/accounts/alice", "")
		if err != nil {
			t.Fatal(err)
		}
		if alice.Balance < int64(len(acked)) || alice.Balance > int64(len(sent)) {
			t.Fatalf("alice has %d, but %d deposits were acknowledged and %d sent", alice.Balance, len(acked), len(sent))
		}
		for _, id := range acked {
			status, r, err := call(client, "POST", url+"/transactions", deposit(id))
			if err != nil || status != 200 || !r.Replayed {
				t.Fatalf("acknowledged deposit %s is missing: %d, %+v, %v", id, status, r, err)
			}
		}
		if status, _, err := call(client, "GET", url+"/check", ""); status != 200 {
			t.Fatalf("check: %d, %v", status, err)
		}
		t.Logf("round %d: %d sent, %d acknowledged, %d found", round, len(sent), len(acked), alice.Balance)
	}
}
