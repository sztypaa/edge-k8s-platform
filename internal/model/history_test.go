package model

import (
	"fmt"
	"math"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"k8s-mqtt-agent/pkg/protocol"
)

func TestExecutionTrackerLaplaceAndWindowEviction(t *testing.T) {
	tr := NewExecutionTracker(4, 1.0, 1.0) // (s + 1) / (n + 2)
	check := func(want float64) {
		t.Helper()
		if got := tr.SuccessRate(); math.Abs(got-want) > 1e-9 {
			t.Fatalf("SuccessRate() = %v, want %v", got, want)
		}
	}

	check(0.5)
	tr.RecordResult(protocol.TaskResult{Status: protocol.TaskStatusSucceeded})
	tr.RecordResult(protocol.TaskResult{Status: protocol.TaskStatusSucceeded})
	check(0.75) // (2+1)/(2+2)

	tr.Record(false) // resignation / disconnect
	tr.RecordResult(protocol.TaskResult{Status: protocol.TaskStatusFailed})
	check(0.5) // (2+1)/(4+2)

	// Evict the two initial successes with two failures -> s=0, n=4
	tr.RecordResult(protocol.TaskResult{Status: protocol.TaskStatusTimeout})
	tr.Record(false)
	check(1.0 / 6.0)

	// Recover with 4 successes -> s=4, n=4
	for i := 0; i < 4; i++ {
		tr.Record(true)
	}
	check(5.0 / 6.0)
}

func TestExecutionTrackerConcurrency(t *testing.T) {
	tr := NewExecutionTracker(8, 0, 0)
	if tr.SuccessRate() != 1.0 {
		t.Fatalf("empty zero-prior tracker = %v, want 1.0", tr.SuccessRate())
	}
	var wg sync.WaitGroup
	for g := 0; g < 4; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 40; i++ {
				tr.Record(i%2 == 0)
				_ = tr.SuccessRate()
			}
		}()
	}
	wg.Wait()
}

func TestExecutionTrackerDefaultsStartAtMaxAndDropOnFailure(t *testing.T) {
	tr := NewExecutionTracker(DefaultSuccessWindowSize, DefaultLaplaceAlpha, DefaultLaplaceBeta)
	check := func(want float64) {
		t.Helper()
		if got := tr.SuccessRate(); math.Abs(got-want) > 1e-9 {
			t.Fatalf("SuccessRate() = %v, want %v", got, want)
		}
	}

	check(1.0) // new cluster starts at the maximum
	tr.Record(true)
	check(1.0) // successes keep it at the maximum
	tr.Record(false)
	check(2.0 / 3.0) // (1+1)/(2+1)

	for i := 0; i < DefaultSuccessWindowSize; i++ {
		tr.Record(false)
	}
	check(1.0 / float64(DefaultSuccessWindowSize+1)) // full window of failures
}

func TestExecutionTrackerPersistsWindowAcrossRestart(t *testing.T) {
	const window = 8
	dir := t.TempDir()
	logFile := filepath.Join(dir, "task_history.log")
	tr := NewExecutionTracker(window, 1.0, 0.0, logFile)

	// 5 warm-up successes, then a full window of 8 mixed outcomes (i = 0, 3, 6 fail -> 3 FAIL, 5 OK).
	for i := 0; i < 5; i++ {
		tr.RecordTask(fmt.Sprintf("warmup-%d", i), true)
	}
	for i := 0; i < window; i++ {
		tr.RecordTask(fmt.Sprintf("job-%d", i), i%3 != 0)
	}
	before := tr.SuccessRate()
	if want := (5.0 + 1.0) / (window + 1.0); math.Abs(before-want) > 1e-9 {
		t.Fatalf("SuccessRate() = %v, want %v", before, want)
	}

	raw, err := os.ReadFile(logFile)
	if err != nil {
		t.Fatalf("read history file: %v", err)
	}
	lines := strings.Split(strings.TrimSpace(string(raw)), "\n")
	if len(lines) != window {
		t.Fatalf("persisted line count = %d, want window size %d", len(lines), window)
	}
	if strings.Contains(string(raw), "warmup-") {
		t.Fatalf("entries older than the window were not evicted:\n%s", raw)
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 1 {
		t.Fatalf("temporary files left next to the history file: %v", entries)
	}

	// Restart with the same window restores exactly the same state.
	if got := NewExecutionTracker(window, 1.0, 0.0, logFile).SuccessRate(); math.Abs(got-before) > 1e-9 {
		t.Fatalf("restarted SuccessRate() = %v, want restored %v", got, before)
	}

	// Restart with a smaller window keeps only its newest entries: job-4..job-7 -> 1 FAIL (job-6), 3 OK.
	if got, want := NewExecutionTracker(4, 1.0, 0.0, logFile).SuccessRate(), (3.0+1.0)/(4.0+1.0); math.Abs(got-want) > 1e-9 {
		t.Fatalf("restarted with window 4: SuccessRate() = %v, want %v", got, want)
	}
}

func TestWriteFileAtomicReplacesContent(t *testing.T) {
	path := filepath.Join(t.TempDir(), "nested", "history.log")
	for _, content := range []string{"first\n", "second\n"} {
		if err := writeFileAtomic(path, []byte(content)); err != nil {
			t.Fatalf("writeFileAtomic: %v", err)
		}
		got, err := os.ReadFile(path)
		if err != nil || string(got) != content {
			t.Fatalf("content = %q, %v; want %q", got, err, content)
		}
	}
	entries, _ := os.ReadDir(filepath.Dir(path))
	if len(entries) != 1 {
		t.Fatalf("temporary files left behind: %v", entries)
	}
}
