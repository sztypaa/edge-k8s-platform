package model

import (
	"fmt"
	"log"
	"math"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"
	"unicode"

	"k8s-mqtt-agent/pkg/protocol"
)

// Default success-rate window and Laplace priors.
//
// With alpha = 1 and beta = 0 a new cluster (empty window) starts at the maximum
// SuccessRate = (0 + 1) / (0 + 1 + 0) = 1 and every failure lowers it, e.g. 1 / 2 after
// the first failure and 1 / (N + 1) when all N tasks in a full window failed.
// A cluster that never fails stays at 1, because (n + 1) / (n + 1) = 1.
const (
	DefaultSuccessWindowSize = 20
	DefaultLaplaceAlpha      = 1.0
	DefaultLaplaceBeta       = 0.0
)

// ExecutionTracker maintains a fixed-size sliding window (ring buffer) of the last N task
// outcomes in memory and computes the Laplace-smoothed success rate (s + alpha) / (n + alpha + beta) in O(1).
// When a log path is given, the same N outcomes are kept in a rolling file, so a restarted agent
// resumes with its recent reliability instead of the empty-window default.
type ExecutionTracker struct {
	mu        sync.RWMutex
	buf       []bool
	head      int
	count     int
	successes int
	alpha     float64
	beta      float64

	logPath    string
	recent     []string
	seq        uint64
	persistMu  sync.Mutex
	writtenSeq uint64
}

// NewExecutionTracker creates an [ExecutionTracker] with window size N, Laplace priors alpha, beta,
// and an optional file path used to load and persist the last N (= windowSize) outcomes.
func NewExecutionTracker(windowSize int, alpha, beta float64, logPath ...string) *ExecutionTracker {
	if windowSize <= 0 {
		windowSize = DefaultSuccessWindowSize
	}
	if alpha < 0 || math.IsNaN(alpha) || math.IsInf(alpha, 0) {
		alpha = 0
	}
	if beta < 0 || math.IsNaN(beta) || math.IsInf(beta, 0) {
		beta = 0
	}
	var path string
	if len(logPath) > 0 {
		path = strings.TrimSpace(logPath[0])
	}
	t := &ExecutionTracker{
		buf:     make([]bool, windowSize),
		alpha:   alpha,
		beta:    beta,
		logPath: path,
	}
	if path != "" {
		t.recent = make([]string, 0, windowSize)
		t.loadFromFile()
	}
	return t
}

// Record pushes an anonymous task outcome (true = Succeeded, false = cluster/connection failure) into the window.
func (t *ExecutionTracker) Record(succeeded bool) {
	t.RecordTask("-", succeeded)
}

// RecordTask pushes a task outcome associated with taskID into the window and updates the N-task log file.
func (t *ExecutionTracker) RecordTask(taskID string, succeeded bool) {
	t.mu.Lock()
	t.recordLocked(succeeded)

	var payload string
	var seq uint64
	if t.logPath != "" {
		line := formatLogLine(time.Now().UTC(), taskID, succeeded)
		if len(t.recent) < len(t.buf) {
			t.recent = append(t.recent, line)
		} else {
			copy(t.recent, t.recent[1:])
			t.recent[len(t.recent)-1] = line
		}
		t.seq++
		seq = t.seq
		payload = strings.Join(t.recent, "\n") + "\n"
	}
	t.mu.Unlock()

	if seq > 0 {
		t.persistSnapshot(seq, payload)
	}
}

// RecordResult records true iff res.Status == [protocol.TaskStatusSucceeded].
func (t *ExecutionTracker) RecordResult(res protocol.TaskResult) {
	t.RecordTask(res.TaskID, res.Status == protocol.TaskStatusSucceeded)
}

func (t *ExecutionTracker) recordLocked(succeeded bool) {
	if t.count == len(t.buf) && t.buf[t.head] {
		t.successes--
	}
	t.buf[t.head] = succeeded
	t.head = (t.head + 1) % len(t.buf)
	if t.count < len(t.buf) {
		t.count++
	}
	if succeeded {
		t.successes++
	}
}

// SuccessRate returns the Laplace-smoothed success rate in [0, 1] (or 1.0 when window and priors are 0).
func (t *ExecutionTracker) SuccessRate() float64 {
	t.mu.RLock()
	s, n, alpha, beta := t.successes, t.count, t.alpha, t.beta
	t.mu.RUnlock()

	denom := float64(n) + alpha + beta
	if denom <= 0 {
		return 1.0
	}
	return min(max((float64(s)+alpha)/denom, 0), 1)
}

func (t *ExecutionTracker) loadFromFile() {
	data, err := os.ReadFile(t.logPath)
	if err != nil {
		if !os.IsNotExist(err) {
			log.Printf("[WARN] Failed to read task history %s: %v", t.logPath, err)
		}
		return
	}

	type parsed struct {
		line string
		ok   bool
	}
	var entries []parsed
	for _, raw := range strings.Split(string(data), "\n") {
		line := strings.TrimSpace(raw)
		if line == "" {
			continue
		}
		fields := strings.Fields(line)
		if len(fields) < 2 || (fields[1] != "OK" && fields[1] != "FAIL") {
			continue
		}
		entries = append(entries, parsed{line: line, ok: fields[1] == "OK"})
	}
	if n := len(t.buf); len(entries) > n {
		entries = entries[len(entries)-n:]
	}
	for _, e := range entries {
		t.recordLocked(e.ok)
		t.recent = append(t.recent, e.line)
	}
}

// persistSnapshot atomically replaces the history file with payload: it writes a uniquely named
// temporary file in the same directory, fsyncs it, renames it over the old file and fsyncs the
// directory, so after a crash or power loss the file holds either the old or the new snapshot.
func (t *ExecutionTracker) persistSnapshot(seq uint64, payload string) {
	t.persistMu.Lock()
	defer t.persistMu.Unlock()
	if seq <= t.writtenSeq {
		return
	}
	if err := writeFileAtomic(t.logPath, []byte(payload)); err != nil {
		log.Printf("[WARN] Failed to persist task history %s: %v", t.logPath, err)
		return
	}
	t.writtenSeq = seq
}

func writeFileAtomic(path string, data []byte) (err error) {
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	tmp, err := os.CreateTemp(dir, filepath.Base(path)+".tmp-*")
	if err != nil {
		return err
	}
	tmpName := tmp.Name()
	defer func() {
		if err != nil {
			_ = tmp.Close()
			_ = os.Remove(tmpName)
		}
	}()
	if _, err = tmp.Write(data); err != nil {
		return err
	}
	if err = tmp.Sync(); err != nil {
		return err
	}
	if err = tmp.Close(); err != nil {
		return err
	}
	if err = os.Rename(tmpName, path); err != nil {
		return err
	}
	// Persist the rename itself; not supported on every platform, so failures are ignored.
	if d, derr := os.Open(dir); derr == nil {
		_ = d.Sync()
		_ = d.Close()
	}
	return nil
}

func formatLogLine(ts time.Time, taskID string, succeeded bool) string {
	status := "FAIL"
	if succeeded {
		status = "OK"
	}
	cleanID := strings.Map(func(r rune) rune {
		if unicode.IsSpace(r) {
			return '_'
		}
		return r
	}, strings.TrimSpace(taskID))
	if cleanID == "" {
		cleanID = "-"
	}
	return fmt.Sprintf("%s %s %s", ts.Format(time.RFC3339), status, cleanID)
}
