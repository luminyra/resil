//go:build unix

package resil

import (
	"runtime"
	"syscall"
	"time"
)

// newCPUReader returns a function that reports the process's cumulative
// CPU seconds, user and system, from getrusage, and the CPU seconds
// available to it, elapsed time times GOMAXPROCS, both counted from when
// newCPUReader was called.
// getrusage is current at every call, unlike runtime/metrics, whose CPU
// totals move only when a garbage collection ends.
func newCPUReader() func() (busy, total float64) {
	start, base := time.Now(), used()
	return func() (busy, total float64) {
		u := used()
		if u < 0 {
			return 0, 0 // no new sample; the shedder skips it
		}
		return u - base, time.Since(start).Seconds() * float64(runtime.GOMAXPROCS(0))
	}
}

// used returns the process's user and system CPU seconds, or -1 if
// getrusage fails.
func used() float64 {
	var ru syscall.Rusage
	if syscall.Getrusage(syscall.RUSAGE_SELF, &ru) != nil {
		return -1
	}
	return seconds(ru.Utime) + seconds(ru.Stime)
}

func seconds(tv syscall.Timeval) float64 {
	return float64(tv.Sec) + float64(tv.Usec)/1e6
}
