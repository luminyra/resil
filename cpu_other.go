//go:build unix && !linux

package resil

// cpuLimit returns 0: only Linux has cgroup CPU limits.
func cpuLimit() float64 { return 0 }
