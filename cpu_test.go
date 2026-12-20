package resil

import (
	"runtime"
	"testing"
	"testing/fstest"
	"time"
)

// A GOMAXPROCS change must not make the available CPU time go back, which
// froze the shedder, or count past time at the new value.
func TestCPUClockFollowsCPUChanges(t *testing.T) {
	now := time.Unix(0, 0)
	cpus := 4.0
	c := newCPUClock(func() time.Time { return now }, func() float64 { return cpus })
	now = now.Add(10 * time.Second)
	if got := c.advance(); got != 40 {
		t.Fatalf("after 10s at 4 CPUs: %v, want 40", got)
	}
	cpus = 2
	now = now.Add(time.Second)
	if got := c.advance(); got != 42 {
		t.Fatalf("after 1s more at 2 CPUs: %v, want 42 (elapsed × current CPUs would give 22)", got)
	}
	cpus = 8
	now = now.Add(time.Second)
	if got := c.advance(); got != 50 {
		t.Fatalf("after 1s more at 8 CPUs: %v, want 50", got)
	}
	now = now.Add(-time.Second) // a clock step back adds nothing
	if got := c.advance(); got != 50 {
		t.Fatalf("after a step back: %v, want 50", got)
	}
}

func TestAvailableCPUs(t *testing.T) {
	procs := float64(runtime.GOMAXPROCS(0))
	if got := availableCPUs(func() float64 { return 0 }); got != procs {
		t.Errorf("no limit: %v, want GOMAXPROCS %v", got, procs)
	}
	if got := availableCPUs(func() float64 { return 0.5 }); got != 0.5 {
		t.Errorf("limit 0.5: %v, want 0.5", got)
	}
	if got := availableCPUs(func() float64 { return procs + 4 }); got != procs {
		t.Errorf("limit above GOMAXPROCS: %v, want %v", got, procs)
	}
}

func TestCgroupCPULimit(t *testing.T) {
	file := func(s string) *fstest.MapFile { return &fstest.MapFile{Data: []byte(s)} }
	tests := []struct {
		name string
		fsys fstest.MapFS
		want float64
	}{
		{"no proc file", fstest.MapFS{}, 0},
		{"v2 namespaced", fstest.MapFS{
			"proc/self/cgroup":      file("0::/\n"),
			"sys/fs/cgroup/cpu.max": file("50000 100000\n"),
		}, 0.5},
		{"v2 unlimited", fstest.MapFS{
			"proc/self/cgroup":      file("0::/\n"),
			"sys/fs/cgroup/cpu.max": file("max 100000\n"),
		}, 0},
		{"v2 parent lower", fstest.MapFS{
			"proc/self/cgroup":                    file("0::/kubepods/pod1\n"),
			"sys/fs/cgroup/kubepods/pod1/cpu.max": file("150000 100000\n"),
			"sys/fs/cgroup/kubepods/cpu.max":      file("120000 100000\n"),
			"sys/fs/cgroup/cpu.max":               file("max 100000\n"),
		}, 1.2},
		{"v2 own cgroup at mount", fstest.MapFS{
			"proc/self/cgroup":      file("0::/docker/abc\n"),
			"sys/fs/cgroup/cpu.max": file("25000 100000\n"),
		}, 0.25},
		{"v2 escape attempt stays in mount", fstest.MapFS{
			"proc/self/cgroup": file("0::/../../etc\n"),
			"etc/cpu.max":      file("1 100000\n"),
		}, 0},
		{"v1", fstest.MapFS{
			"proc/self/cgroup": file("12:memory:/x\n11:cpu,cpuacct:/x\nbad line\n"),
			"sys/fs/cgroup/cpu,cpuacct/x/cpu.cfs_quota_us":  file("200000\n"),
			"sys/fs/cgroup/cpu,cpuacct/x/cpu.cfs_period_us": file("100000\n"),
		}, 2},
		{"v1 unlimited", fstest.MapFS{
			"proc/self/cgroup":                    file("4:cpu:/\n"),
			"sys/fs/cgroup/cpu/cpu.cfs_quota_us":  file("-1\n"),
			"sys/fs/cgroup/cpu/cpu.cfs_period_us": file("100000\n"),
		}, 0},
		{"v1 missing period", fstest.MapFS{
			"proc/self/cgroup":                   file("4:cpu:/\n"),
			"sys/fs/cgroup/cpu/cpu.cfs_quota_us": file("50000\n"),
		}, 0},
		{"malformed", fstest.MapFS{
			"proc/self/cgroup":      file("nocolon\n0:onlyone\n0::/\n"),
			"sys/fs/cgroup/cpu.max": file("abc 100000\n"),
		}, 0},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := cgroupCPULimit(tt.fsys); got != tt.want {
				t.Errorf("got %v, want %v", got, tt.want)
			}
		})
	}
}
