package store

import (
	"fmt"
	"path/filepath"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"raft-ledger/ledger"
	"raft-ledger/wal"
)

// BenchmarkGroupCommit measures durable writes on the real disk, with and
// without group commit. It calls the store directly, so HTTP is not included.
func BenchmarkGroupCommit(b *testing.B) {
	for _, limit := range []int{1, maxBatch} {
		for _, clients := range []int{1, 8, 64} {
			b.Run(fmt.Sprintf("maxbatch=%d/clients=%d", limit, clients), func(b *testing.B) {
				s, err := load(wal.OS{}, filepath.Join(b.TempDir(), "log"), limit)
				if err != nil {
					b.Fatal(err)
				}
				go s.run()
				defer s.Close()
				for _, a := range []ledger.Account{{ID: "bank", AllowOverdraft: true}, {ID: "alice"}} {
					if _, err := s.CreateAccount(a); err != nil {
						b.Fatal(err)
					}
				}

				latencies := make([]time.Duration, b.N)
				var next atomic.Int64
				var wg sync.WaitGroup
				b.ResetTimer()
				for range clients {
					wg.Go(func() {
						for {
							i := int(next.Add(1)) - 1
							if i >= b.N {
								return
							}
							start := time.Now()
							if _, err := s.Post(transfer(fmt.Sprint(i), "bank", "alice", 1)); err != nil {
								b.Error(err)
								return
							}
							latencies[i] = time.Since(start)
						}
					})
				}
				wg.Wait()
				b.StopTimer()

				slices.Sort(latencies)
				ms := func(percent int) float64 {
					return latencies[(b.N-1)*percent/100].Seconds() * 1000
				}
				b.ReportMetric(float64(b.N)/b.Elapsed().Seconds(), "tx/s")
				b.ReportMetric(ms(50), "p50-ms")
				b.ReportMetric(ms(99), "p99-ms")
				b.ReportMetric(0, "ns/op") // hide it; tx/s says the same
			})
		}
	}
}
