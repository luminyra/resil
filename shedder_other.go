//go:build !unix

package resil

import "runtime/metrics"

// newCPUReader returns a function that reads the process's cumulative busy
// and total CPU seconds from runtime/metrics. Busy time leaves out idle time
// and the garbage collector's work on otherwise idle processors, which it
// does only because they were idle. The runtime updates these totals when a
// garbage collection ends, so a reading can be one cycle old.
func newCPUReader() func() (busy, total float64) {
	samples := []metrics.Sample{
		{Name: "/cpu/classes/total:cpu-seconds"},
		{Name: "/cpu/classes/idle:cpu-seconds"},
		{Name: "/cpu/classes/gc/mark/idle:cpu-seconds"},
	}
	return func() (busy, total float64) {
		metrics.Read(samples)
		total = samples[0].Value.Float64()
		return total - samples[1].Value.Float64() - samples[2].Value.Float64(), total
	}
}
