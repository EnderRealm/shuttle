//go:build darwin

package sandbox

import (
	"runtime"
	"sync"
	"testing"
	"time"
)

// deepen grows the calling goroutine's stack, which leaves the next garbage
// collection a stack to shrink, and so to move.
//
//go:noinline
func deepen(n int) byte {
	var pad [1024]byte
	pad[n] = byte(n)
	if n == 0 {
		return pad[0]
	}
	return deepen(n-1) + pad[n/2]
}

// The kernel writes the path through a bare address, so a stack that moves
// before the call must take that address with it. Where it does not, the
// path lands in freed stack memory: the spelling reads empty, or the process
// crashes on a frame the path overwrote.
func TestFilesystemSpellingSurvivesStackMoves(t *testing.T) {
	dir := t.TempDir()
	want, err := filesystemSpelling(dir)
	if err != nil {
		t.Fatal(err)
	}
	end := time.Now().Add(3 * time.Second)
	var wg sync.WaitGroup
	for range 6 {
		wg.Go(func() {
			for time.Now().Before(end) {
				deepen(30)
				for range 20 {
					if got, err := filesystemSpelling(dir); err != nil || got != want {
						t.Errorf("filesystemSpelling(%s) = %q, %v, want %q", dir, got, err, want)
						return
					}
				}
			}
		})
	}
	for time.Now().Before(end) {
		runtime.GC()
	}
	wg.Wait()
}
