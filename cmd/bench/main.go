// Command bench measures a cluster on this computer, with fsync on.
//
//	go run ./cmd/bench               throughput and latency
//	go run ./cmd/bench -failover 30  how long writes stop when the leader dies
//
// Results are printed and saved in bench/results.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"raft-ledger/client"
	"raft-ledger/internal/localcluster"
	"raft-ledger/ledger"
)

type report struct {
	Date      string `json:"date"`
	Commit    string `json:"commit"`
	GoVersion string `json:"go_version"`
	OS        string `json:"os"`
	CPU       string `json:"cpu"`
	Disk      string `json:"disk"`
	Note      string `json:"note"`

	Load     []loadResult    `json:"load,omitempty"`
	Failover *failoverResult `json:"failover,omitempty"`
}

type loadResult struct {
	Nodes        int     `json:"nodes"`
	Clients      int     `json:"clients"`
	MaxBatch     int     `json:"max_batch"`
	Transactions int     `json:"transactions"`
	Seconds      float64 `json:"seconds"`
	PerSecond    float64 `json:"tx_per_second"`
	P50          float64 `json:"p50_ms"`
	P95          float64 `json:"p95_ms"`
	P99          float64 `json:"p99_ms"`
	CPU          float64 `json:"cpu_percent"` // of all cores, for nodes and clients together
}

type failoverResult struct {
	Nodes  int       `json:"nodes"`
	Trials []float64 `json:"trials_ms"` // in the order they ran
	P50    float64   `json:"p50_ms"`
	P95    float64   `json:"p95_ms"`
	Max    float64   `json:"max_ms"`
}

func main() {
	nodes := flag.String("nodes", "1,3,5", "cluster sizes")
	clients := flag.String("clients", "1,16,64", "numbers of clients")
	batches := flag.String("batch", "64", "most writes per fsync; 1 turns group commit off")
	duration := flag.Duration("duration", 4*time.Second, "measured time for each combination")
	failover := flag.Int("failover", 0, "instead, kill the leader of 5 nodes this many times")
	out := flag.String("out", "bench/results", "directory for the results")
	flag.Parse()

	r := environment()
	fmt.Printf("%s, %s, %s, %s, commit %s\n%s\n\n", r.CPU, r.Disk, r.OS, r.GoVersion, r.Commit, r.Note)
	kind := "load"
	if *failover > 0 {
		kind = "failover"
		result, err := measureFailover(*failover)
		if err != nil {
			log.Fatal(err)
		}
		r.Failover = &result
	} else {
		fmt.Println("| Nodes | Clients | Batch limit | tx/s | p50 ms | p95 ms | p99 ms | CPU |\n|---|---|---|---|---|---|---|---|")
		for _, n := range numbers(*nodes) {
			for _, batch := range numbers(*batches) {
				for _, c := range numbers(*clients) {
					result, err := measureLoad(n, c, batch, *duration)
					if err != nil {
						log.Fatal(err)
					}
					r.Load = append(r.Load, result)
					fmt.Printf("| %d | %d | %d | %.0f | %.1f | %.1f | %.1f | %.0f%% |\n",
						n, c, batch, result.PerSecond, result.P50, result.P95, result.P99, result.CPU)
				}
			}
		}
	}

	data, err := json.MarshalIndent(r, "", "  ")
	if err != nil {
		log.Fatal(err)
	}
	path := filepath.Join(*out, fmt.Sprintf("%s-%s.json", time.Now().Format("20060102-150405"), kind))
	if err := os.WriteFile(path, append(data, '\n'), 0o644); err != nil {
		log.Fatal(err)
	}
	fmt.Printf("\nsaved %s\n", path)
}

func numbers(list string) (result []int) {
	for text := range strings.SplitSeq(list, ",") {
		n, err := strconv.Atoi(text)
		if err != nil || n < 1 {
			log.Fatalf("%q is not a positive number", text)
		}
		result = append(result, n)
	}
	return result
}

// startCluster starts a fresh cluster with the two accounts that the load uses.
func startCluster(size, clients, batch int) (*localcluster.Cluster, *client.Client, func(), error) {
	dir, err := os.MkdirTemp("", "raft-ledger-bench-")
	if err != nil {
		return nil, nil, nil, err
	}
	cluster, err := localcluster.Start(size, dir, batch)
	if err != nil {
		os.RemoveAll(dir)
		return nil, nil, nil, err
	}
	stop := func() {
		cluster.Stop()
		os.RemoveAll(dir)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	c := client.New(cluster.Addrs(), clients)
	for _, a := range []ledger.Account{{ID: "bank", AllowOverdraft: true}, {ID: "alice"}} {
		if _, err := c.CreateAccount(ctx, a); err != nil {
			stop()
			return nil, nil, nil, err
		}
	}
	return cluster, c, stop, nil
}

func deposit(id string) ledger.Transaction {
	return ledger.Transaction{ID: id, Entries: []ledger.Entry{
		{Account: "bank", Side: ledger.Debit, Amount: 1},
		{Account: "alice", Side: ledger.Credit, Amount: 1},
	}}
}

// measureLoad lets each client send one transaction after another. The first
// second is not counted.
func measureLoad(nodes, clients, batch int, duration time.Duration) (loadResult, error) {
	_, c, stop, err := startCluster(nodes, clients, batch)
	if err != nil {
		return loadResult{}, err
	}
	defer stop()

	ctx, cancel := context.WithTimeout(context.Background(), duration+time.Minute)
	defer cancel()
	from := time.Now().Add(time.Second)
	to := from.Add(duration)
	var mu sync.Mutex
	var latencies []time.Duration
	var firstErr error
	var wg sync.WaitGroup
	started, cpuBefore := time.Now(), cpuTime()
	for i := range clients {
		wg.Go(func() {
			var mine []time.Duration
			var err error
			for n := 0; time.Now().Before(to); n++ {
				start := time.Now()
				if _, err = c.Post(ctx, deposit(fmt.Sprintf("c%d-%d", i, n))); err != nil {
					break
				}
				// Count what finished inside the measured time.
				if end := time.Now(); end.After(from) && end.Before(to) {
					mine = append(mine, end.Sub(start))
				}
			}
			mu.Lock()
			defer mu.Unlock()
			latencies = append(latencies, mine...)
			if err != nil {
				firstErr = err
			}
		})
	}
	wg.Wait()
	cpu := (cpuTime() - cpuBefore).Seconds() / time.Since(started).Seconds() / float64(runtime.NumCPU())
	if firstErr != nil {
		return loadResult{}, firstErr
	}
	if len(latencies) == 0 {
		return loadResult{}, fmt.Errorf("no transaction finished in %v", duration)
	}
	slices.Sort(latencies)
	return loadResult{
		Nodes: nodes, Clients: clients, MaxBatch: batch,
		Transactions: len(latencies), Seconds: duration.Seconds(),
		PerSecond: float64(len(latencies)) / duration.Seconds(),
		P50:       ms(percentile(latencies, 50)), P95: ms(percentile(latencies, 95)), P99: ms(percentile(latencies, 99)),
		CPU: cpu * 100,
	}, nil
}

// measureFailover kills the leader again and again. Each trial is the time from
// just before the kill to the first success of a write started after it.
func measureFailover(trials int) (failoverResult, error) {
	const nodes = 5
	cluster, c, stop, err := startCluster(nodes, 1, 64)
	if err != nil {
		return failoverResult{}, err
	}
	defer stop()
	var times []time.Duration
	for i := range trials {
		leader, err := cluster.WaitForLeader(30 * time.Second)
		if err != nil {
			return failoverResult{}, err
		}
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		// One write first, so that the client knows the leader.
		if _, err := c.Post(ctx, deposit(fmt.Sprintf("before-%d", i))); err != nil {
			cancel()
			return failoverResult{}, err
		}
		start := time.Now()
		if err := cluster.Kill(leader); err != nil {
			cancel()
			return failoverResult{}, err
		}
		_, err = c.Post(ctx, deposit(fmt.Sprintf("after-%d", i)))
		cancel()
		if err != nil {
			return failoverResult{}, err
		}
		times = append(times, time.Since(start))
		fmt.Printf("trial %2d: node %d killed, writes back after %4.0f ms\n", i+1, leader, ms(times[i]))
		if err := cluster.Restart(leader); err != nil {
			return failoverResult{}, err
		}
	}
	result := failoverResult{Nodes: nodes}
	for _, t := range times {
		result.Trials = append(result.Trials, ms(t))
	}
	slices.Sort(times)
	result.P50, result.P95, result.Max = ms(percentile(times, 50)), ms(percentile(times, 95)), ms(times[len(times)-1])
	fmt.Printf("\n%d trials: p50 %.0f ms, p95 %.0f ms, max %.0f ms\n", trials, result.P50, result.P95, result.Max)
	return result, nil
}

// percentile returns the smallest value that at least p percent of the sorted
// values do not exceed.
func percentile(sorted []time.Duration, p int) time.Duration {
	return sorted[(len(sorted)*p+99)/100-1]
}

func ms(d time.Duration) float64 { return float64(d.Microseconds()) / 1000 }

// cpuTime returns the processor time this process has used on all cores.
func cpuTime() time.Duration {
	var usage syscall.Rusage
	if err := syscall.Getrusage(syscall.RUSAGE_SELF, &usage); err != nil {
		return 0
	}
	return time.Duration(usage.Utime.Nano() + usage.Stime.Nano())
}

func environment() report {
	r := report{
		Date:      time.Now().Format(time.RFC3339),
		Commit:    output("git", "rev-parse", "--short", "HEAD"),
		GoVersion: runtime.Version(),
		OS:        runtime.GOOS + "/" + runtime.GOARCH,
		Note:      "All nodes and clients ran in one process on one computer: no real network latency, and one shared disk.",
	}
	if output("git", "status", "--porcelain", "--", "*.go", "go.mod") != "" {
		r.Commit += "-dirty"
	}
	if runtime.GOOS == "darwin" {
		r.OS = "macOS " + output("sw_vers", "-productVersion") + " " + runtime.GOARCH
		r.CPU = output("sysctl", "-n", "machdep.cpu.brand_string")
		r.Disk = field(output("diskutil", "info", "disk0"), "Device / Media Name:")
	} else {
		cpu, _ := os.ReadFile("/proc/cpuinfo")
		r.CPU = strings.TrimSpace(strings.TrimPrefix(field(string(cpu), "model name"), ":"))
		r.Disk = strings.Join(strings.Fields(output("lsblk", "-dno", "MODEL")), " ")
	}
	for _, s := range []*string{&r.Commit, &r.CPU, &r.Disk} {
		if *s == "" {
			*s = "unknown"
		}
	}
	return r
}

// output runs a command and returns what it prints, or "" if it fails.
func output(name string, args ...string) string {
	out, err := exec.Command(name, args...).Output()
	if err != nil {
		return ""
	}
	return strings.TrimSpace(string(out))
}

// field returns the rest of the first line that starts with a label.
func field(text, label string) string {
	for line := range strings.Lines(text) {
		if rest, ok := strings.CutPrefix(strings.TrimSpace(line), label); ok {
			return strings.TrimSpace(rest)
		}
	}
	return ""
}
