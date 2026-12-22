//go:build js && wasm

// Command webdemo is the browser version of the dashboard. It runs a simulated
// cluster inside the page. build-web.sh compiles it.
package main

import (
	"math/rand/v2"
	"syscall/js"
	"time"

	"raft-ledger/internal/dashboard"
	"raft-ledger/internal/sim"
)

func main() {
	start := time.Now()
	var board *dashboard.Dashboard
	cluster := sim.NewLive(rand.Uint64(), func() { board.CountTransfer() })
	board = dashboard.New(cluster, sim.LiveTotal, func() time.Time { return start.Add(cluster.Elapsed()) })
	nextSample := dashboard.SampleInterval

	js.Global().Set("raftDemo", js.ValueOf(map[string]any{
		// advance(milliseconds) lets time pass. It returns "" or a reason to stop.
		"advance": js.FuncOf(func(_ js.Value, args []js.Value) any {
			end := cluster.Elapsed() + time.Duration(args[0].Float()*float64(time.Millisecond))
			for cluster.Elapsed() < end {
				if err := cluster.Advance(min(end, nextSample) - cluster.Elapsed()); err != nil {
					return "Stopped, because a check failed: " + err.Error()
				}
				if cluster.Elapsed() >= nextSample {
					board.Sample()
					nextSample += dashboard.SampleInterval
				}
			}
			if cluster.Finished() {
				return "The demo has ended. Reload the page to start again."
			}
			return ""
		}),
		// snapshot() returns what the page shows, as JSON.
		"snapshot": js.FuncOf(func(js.Value, []js.Value) any {
			data, err := board.JSON()
			if err != nil {
				return "{}"
			}
			return string(data)
		}),
		// act(path) does what a POST to the same path does in cmd/cluster. It
		// returns "" or an error.
		"act": js.FuncOf(func(_ js.Value, args []js.Value) any {
			err := board.Do(args[0].String())
			board.Sample()
			if err != nil {
				return err.Error()
			}
			return ""
		}),
	}))
	select {} // the page calls the functions from now on
}
