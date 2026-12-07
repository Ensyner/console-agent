package host

import (
	"bufio"
	"os"
	"runtime"
	"strconv"
	"strings"
	"syscall"
	"time"
)

type Snapshot struct {
	CPUCount        int
	MemoryUsedRatio float64
	MemoryKnown     bool
	DiskUsedRatio   float64
	DiskKnown       bool
	CollectedAt     time.Time
}

func Read(path string) Snapshot {
	snapshot := Snapshot{
		CPUCount:    runtime.NumCPU(),
		CollectedAt: time.Now().UTC(),
	}
	if used, ok := memoryUsedRatio(); ok {
		snapshot.MemoryUsedRatio = used
		snapshot.MemoryKnown = true
	}
	if used, ok := diskUsedRatio(path); ok {
		snapshot.DiskUsedRatio = used
		snapshot.DiskKnown = true
	}
	return snapshot
}

func memoryUsedRatio() (float64, bool) {
	file, err := os.Open("/proc/meminfo")
	if err != nil {
		return 0, false
	}
	defer file.Close()

	var total, available int64
	scanner := bufio.NewScanner(file)
	for scanner.Scan() {
		fields := strings.Fields(scanner.Text())
		if len(fields) < 2 {
			continue
		}
		value, err := strconv.ParseInt(fields[1], 10, 64)
		if err != nil {
			continue
		}
		switch strings.TrimSuffix(fields[0], ":") {
		case "MemTotal":
			total = value
		case "MemAvailable":
			available = value
		}
	}
	if total <= 0 || available < 0 || available > total {
		return 0, false
	}
	return 1 - float64(available)/float64(total), true
}

func diskUsedRatio(path string) (float64, bool) {
	if path == "" {
		path = "."
	}
	var stat syscall.Statfs_t
	if err := syscall.Statfs(path, &stat); err != nil || stat.Blocks == 0 {
		return 0, false
	}
	free := float64(stat.Bavail) / float64(stat.Blocks)
	if free < 0 || free > 1 {
		return 0, false
	}
	return 1 - free, true
}
