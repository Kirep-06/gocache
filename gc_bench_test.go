package gocache

import (
	"bufio"
	"bytes"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"runtime"
	"sort"
	"strings"
	"testing"
	"time"
)

const (
	gcTestEntryCount = 1_000_000
	gcTestKeySize    = 16
	gcTestValSize    = 128
	gcTestCacheSize  = 256 * 1024 * 1024 // 256 MiB, enough for 1M * (24 + 16 + 128) B without eviction
	gcTestRuns       = 5
	gcReportPrefix   = "GC_REPORT_JSON:"
)

type gcReport struct {
	Mode             string  `json:"mode"`
	Entries          int64   `json:"entries"`
	Evacuated        int64   `json:"evacuated"`
	HeapObjects      uint64  `json:"heap_objects"`
	HeapAlloc        uint64  `json:"heap_alloc"`
	HeapInuse        uint64  `json:"heap_inuse"`
	CycleDurationsNs []int64 `json:"cycle_durations_ns"`
	PauseDurationsNs []int64 `json:"pause_durations_ns"`
	CycleMedianNs    int64   `json:"cycle_median_ns"`
	CycleMeanNs      int64   `json:"cycle_mean_ns"`
	PauseMedianNs    int64   `json:"pause_median_ns"`
	PauseMeanNs      int64   `json:"pause_mean_ns"`
}

func fillGCKey(buf []byte, n int) {
	// Writes "key-000000000000" (16 bytes) without heap allocations.
	buf[0] = 'k'
	buf[1] = 'e'
	buf[2] = 'y'
	buf[3] = '-'
	for i := gcTestKeySize - 1; i >= 4; i-- {
		buf[i] = byte('0' + n%10)
		n /= 10
	}
}

func medianInt64(vals []int64) int64 {
	cp := make([]int64, len(vals))
	copy(cp, vals)
	sort.Slice(cp, func(i, j int) bool { return cp[i] < cp[j] })
	mid := len(cp) / 2
	if len(cp)%2 == 1 {
		return cp[mid]
	}
	return (cp[mid-1] + cp[mid]) / 2
}

func meanInt64(vals []int64) int64 {
	var sum int64
	for _, v := range vals {
		sum += v
	}
	return sum / int64(len(vals))
}

func measureGCLoop(t *testing.T, rep *gcReport) {
	t.Helper()

	// Settle any temporary setup garbage before taking steady-state heap metrics.
	runtime.GC()

	var ms runtime.MemStats
	runtime.ReadMemStats(&ms)
	rep.HeapObjects = ms.HeapObjects
	rep.HeapAlloc = ms.HeapAlloc
	rep.HeapInuse = ms.HeapInuse

	rep.CycleDurationsNs = make([]int64, 0, gcTestRuns)
	rep.PauseDurationsNs = make([]int64, 0, gcTestRuns)

	for i := 0; i < gcTestRuns; i++ {
		prevNumGC := ms.NumGC
		start := time.Now()
		runtime.GC()
		elapsed := time.Since(start)

		runtime.ReadMemStats(&ms)
		if ms.NumGC <= prevNumGC {
			t.Fatalf("expected NumGC to advance after runtime.GC(), got %d -> %d", prevNumGC, ms.NumGC)
		}
		pauseNs := int64(ms.PauseNs[(ms.NumGC+255)%256])
		rep.CycleDurationsNs = append(rep.CycleDurationsNs, elapsed.Nanoseconds())
		rep.PauseDurationsNs = append(rep.PauseDurationsNs, pauseNs)
	}

	rep.CycleMedianNs = medianInt64(rep.CycleDurationsNs)
	rep.CycleMeanNs = meanInt64(rep.CycleDurationsNs)
	rep.PauseMedianNs = medianInt64(rep.PauseDurationsNs)
	rep.PauseMeanNs = meanInt64(rep.PauseDurationsNs)
}

func runGoCacheGCWorker(t *testing.T) gcReport {
	t.Helper()

	cache := NewCache(gcTestCacheSize)
	keyBuf := make([]byte, gcTestKeySize)
	valBuf := make([]byte, gcTestValSize)
	for i := range valBuf {
		valBuf[i] = byte(i)
	}

	for i := 0; i < gcTestEntryCount; i++ {
		fillGCKey(keyBuf, i)
		valBuf[0] = byte(i)
		if err := cache.Set(keyBuf, valBuf, 0); err != nil {
			t.Fatalf("cache.Set(%d) failed: %v", i, err)
		}
	}

	entries := cache.EntryCount()
	evacuated := cache.EvacuateCount()
	if entries != gcTestEntryCount {
		t.Fatalf("gocache EntryCount = %d, want %d (evacuated=%d)", entries, gcTestEntryCount, evacuated)
	}
	if evacuated != 0 {
		t.Fatalf("gocache EvacuateCount = %d, want 0", evacuated)
	}

	rep := gcReport{
		Mode:      "gocache",
		Entries:   entries,
		Evacuated: evacuated,
	}
	measureGCLoop(t, &rep)
	runtime.KeepAlive(cache)
	return rep
}

func runMapGCWorker(t *testing.T) gcReport {
	t.Helper()

	m := make(map[string][]byte, gcTestEntryCount)
	keyBuf := make([]byte, gcTestKeySize)
	valTemplate := make([]byte, gcTestValSize)
	for i := range valTemplate {
		valTemplate[i] = byte(i)
	}

	for i := 0; i < gcTestEntryCount; i++ {
		fillGCKey(keyBuf, i)
		v := make([]byte, gcTestValSize)
		copy(v, valTemplate)
		v[0] = byte(i)
		m[string(keyBuf)] = v
	}

	if int64(len(m)) != gcTestEntryCount {
		t.Fatalf("map len = %d, want %d", len(m), gcTestEntryCount)
	}

	rep := gcReport{
		Mode:    "map[string][]byte",
		Entries: int64(len(m)),
	}
	measureGCLoop(t, &rep)
	runtime.KeepAlive(m)
	return rep
}

func TestGCComparisonWorker(t *testing.T) {
	mode := os.Getenv("GOCACHE_GC_MODE")
	if mode == "" {
		return
	}

	var rep gcReport
	switch mode {
	case "gocache":
		rep = runGoCacheGCWorker(t)
	case "map":
		rep = runMapGCWorker(t)
	default:
		t.Fatalf("unknown GOCACHE_GC_MODE=%q", mode)
	}

	data, err := json.Marshal(rep)
	if err != nil {
		t.Fatalf("marshal report: %v", err)
	}
	fmt.Printf("%s%s\n", gcReportPrefix, data)
}

func runIsolatedGCMode(t *testing.T, mode string) gcReport {
	t.Helper()

	exe, err := os.Executable()
	if err != nil {
		t.Fatalf("os.Executable: %v", err)
	}

	cmd := exec.Command(exe, "-test.run=^TestGCComparisonWorker$", "-test.v")
	cmd.Env = append(os.Environ(), "GOCACHE_GC_MODE="+mode)
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr

	if err := cmd.Run(); err != nil {
		t.Fatalf("worker mode=%s failed: %v\nstdout:\n%s\nstderr:\n%s", mode, err, stdout.String(), stderr.String())
	}

	scanner := bufio.NewScanner(&stdout)
	for scanner.Scan() {
		line := scanner.Text()
		if strings.HasPrefix(line, gcReportPrefix) {
			var rep gcReport
			raw := strings.TrimPrefix(line, gcReportPrefix)
			if err := json.Unmarshal([]byte(raw), &rep); err != nil {
				t.Fatalf("unmarshal worker report (%s): %v", raw, err)
			}
			return rep
		}
	}
	t.Fatalf("missing %s in worker output for mode=%s:\n%s", gcReportPrefix, mode, stdout.String())
	return gcReport{}
}

func formatDurationsMs(nsList []int64) string {
	parts := make([]string, len(nsList))
	for i, ns := range nsList {
		parts[i] = fmt.Sprintf("%.3fms", float64(ns)/1e6)
	}
	return "[" + strings.Join(parts, ", ") + "]"
}

func TestGCComparison(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping 1M-entry GC comparison in short mode")
	}

	goCacheRep := runIsolatedGCMode(t, "gocache")
	mapRep := runIsolatedGCMode(t, "map")

	if goCacheRep.Entries != gcTestEntryCount {
		t.Fatalf("gocache entries = %d, want %d", goCacheRep.Entries, gcTestEntryCount)
	}
	if goCacheRep.Evacuated != 0 {
		t.Fatalf("gocache evacuated = %d, want 0", goCacheRep.Evacuated)
	}
	if mapRep.Entries != gcTestEntryCount {
		t.Fatalf("map entries = %d, want %d", mapRep.Entries, gcTestEntryCount)
	}
	if goCacheRep.HeapObjects >= mapRep.HeapObjects {
		t.Fatalf("expected gocache HeapObjects (%d) < map HeapObjects (%d)", goCacheRep.HeapObjects, mapRep.HeapObjects)
	}

	for _, r := range []gcReport{goCacheRep, mapRep} {
		t.Logf(
			"[%s] entries=%d evacuated=%d | HeapObjects=%d HeapAlloc=%.2f MiB HeapInuse=%.2f MiB | "+
				"GC Cycle median=%.3fms mean=%.3fms raw=%s | "+
				"STW Pause median=%.3fms mean=%.3fms raw=%s",
			r.Mode, r.Entries, r.Evacuated,
			r.HeapObjects, float64(r.HeapAlloc)/(1024*1024), float64(r.HeapInuse)/(1024*1024),
			float64(r.CycleMedianNs)/1e6, float64(r.CycleMeanNs)/1e6, formatDurationsMs(r.CycleDurationsNs),
			float64(r.PauseMedianNs)/1e6, float64(r.PauseMeanNs)/1e6, formatDurationsMs(r.PauseDurationsNs),
		)
	}
}
