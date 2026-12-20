package resil

import "os"

// cpuLimit returns the process's cgroup CPU limit in CPUs, or 0 if none.
func cpuLimit() float64 { return cgroupCPULimit(os.DirFS("/")) }
