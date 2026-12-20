package resil

import (
	"io/fs"
	"path"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"time"
)

// cpuClock accumulates the CPU seconds available to the process: each call
// to advance adds the time since the last call times the CPUs the process
// may use now. Summing step by step keeps the total growing when GOMAXPROCS
// or the CPU limit changes while the process runs, which the Go runtime
// does when a container's limit changes.
type cpuClock struct {
	now   func() time.Time
	cpus  func() float64
	last  time.Time
	total float64
}

func newCPUClock(now func() time.Time, cpus func() float64) *cpuClock {
	return &cpuClock{now: now, cpus: cpus, last: now()}
}

// advance returns the CPU seconds available since the clock was created.
func (c *cpuClock) advance() float64 {
	now := c.now()
	if d := now.Sub(c.last); d > 0 {
		c.total += d.Seconds() * c.cpus()
	}
	c.last = now
	return c.total
}

// availableCPUs returns how many CPUs the process can keep busy: GOMAXPROCS,
// or the cgroup CPU limit if that is lower. The runtime rounds a fractional
// limit up, to at least 2, so a process limited to half a CPU can never use
// more than a quarter of GOMAXPROCS × wall time.
func availableCPUs(limit func() float64) float64 {
	procs := float64(runtime.GOMAXPROCS(0))
	if l := limit(); l > 0 && l < procs {
		return l
	}
	return procs
}

// cgroupCPULimit returns the process's CPU bandwidth limit in CPUs, the
// lowest set on its cgroup or any parent, under cgroup v1 or v2, or 0 if
// there is none or it cannot be read. fsys is the root file system.
func cgroupCPULimit(fsys fs.FS) float64 {
	data, err := fs.ReadFile(fsys, "proc/self/cgroup")
	if err != nil {
		return 0
	}
	limit := 0.0
	lower := func(l float64) {
		if l > 0 && (limit == 0 || l < limit) {
			limit = l
		}
	}
	for line := range strings.Lines(string(data)) {
		// hierarchy-ID:controller-list:cgroup-path
		id, rest, ok := strings.Cut(strings.TrimSpace(line), ":")
		if !ok {
			continue
		}
		controllers, dir, ok := strings.Cut(rest, ":")
		if !ok {
			continue
		}
		switch {
		case id == "0" && controllers == "":
			lower(walkCgroup(fsys, "sys/fs/cgroup", dir, readCPUMax))
		case slices.Contains(strings.Split(controllers, ","), "cpu"):
			for _, mount := range []string{"sys/fs/cgroup/cpu", "sys/fs/cgroup/cpu,cpuacct", "sys/fs/cgroup/cpuacct,cpu"} {
				lower(walkCgroup(fsys, mount, dir, readCFSQuota))
			}
		}
	}
	return limit
}

// walkCgroup returns the lowest limit read from dir under mount and each of
// its parents up to mount. Directories that do not exist, as when the
// container sees its own cgroup at the mount point, are skipped.
func walkCgroup(fsys fs.FS, mount, dir string, read func(fs.FS, string) float64) float64 {
	limit := 0.0
	for d := path.Join(mount, path.Clean("/"+dir)); ; d = path.Dir(d) {
		if l := read(fsys, d); l > 0 && (limit == 0 || l < limit) {
			limit = l
		}
		if d == mount || !strings.HasPrefix(d, mount+"/") {
			return limit
		}
	}
}

// readCPUMax reads a cgroup v2 cpu.max file: "max 100000" or
// "quota period" in microseconds.
func readCPUMax(fsys fs.FS, dir string) float64 {
	data, err := fs.ReadFile(fsys, dir+"/cpu.max")
	if err != nil {
		return 0
	}
	quota, period, _ := strings.Cut(strings.TrimSpace(string(data)), " ")
	return ratio(quota, period)
}

// readCFSQuota reads cgroup v1 cpu.cfs_quota_us, -1 for no limit, and
// cpu.cfs_period_us.
func readCFSQuota(fsys fs.FS, dir string) float64 {
	quota, err := fs.ReadFile(fsys, dir+"/cpu.cfs_quota_us")
	if err != nil {
		return 0
	}
	period, err := fs.ReadFile(fsys, dir+"/cpu.cfs_period_us")
	if err != nil {
		return 0
	}
	return ratio(strings.TrimSpace(string(quota)), strings.TrimSpace(string(period)))
}

// ratio returns quota/period, or 0 if either is not a positive number.
func ratio(quota, period string) float64 {
	q, err1 := strconv.ParseFloat(quota, 64)
	p, err2 := strconv.ParseFloat(period, 64)
	if err1 != nil || err2 != nil || q <= 0 || p <= 0 {
		return 0
	}
	return q / p
}
