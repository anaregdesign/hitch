package kv

import (
	"sync"
	"sync/atomic"
)

// Parallel bounds both active RPCs and worker goroutines, regardless of
// input size. Each index belongs to a single worker, including on cancellation.
func Parallel(n int, work func(int)) {
	if n == 1 {
		work(0)
		return
	}
	var cursor atomic.Uint64
	var workers sync.WaitGroup
	for range min(8, n) {
		workers.Go(func() {
			for {
				i := int(cursor.Add(1) - 1)
				if i >= n {
					return
				}
				work(i)
			}
		})
	}
	workers.Wait()
}
