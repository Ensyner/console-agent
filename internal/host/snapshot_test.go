package host

import "testing"

func TestReadReportsCPU(t *testing.T) {
	snapshot := Read(t.TempDir())
	if snapshot.CPUCount < 1 {
		t.Fatalf("cpu: %d", snapshot.CPUCount)
	}
	if snapshot.CollectedAt.IsZero() {
		t.Fatal("coleta sem timestamp")
	}
	if snapshot.DiskUsedRatio < 0 || snapshot.DiskUsedRatio > 1 {
		t.Fatalf("disco: %v", snapshot.DiskUsedRatio)
	}
}
