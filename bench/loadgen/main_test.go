package main

import (
	"encoding/json"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"k8s-mqtt-agent/pkg/protocol"
)

type fakeMessage struct {
	topic   string
	payload []byte
}

func (m fakeMessage) Duplicate() bool   { return false }
func (m fakeMessage) Qos() byte         { return protocol.MQTTQoS }
func (m fakeMessage) Retained() bool    { return false }
func (m fakeMessage) Topic() string     { return m.topic }
func (m fakeMessage) MessageID() uint16 { return 0 }
func (m fakeMessage) Payload() []byte   { return m.payload }
func (m fakeMessage) Ack()              {}

func msg(t *testing.T, topic string, v any) fakeMessage {
	t.Helper()
	data, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	return fakeMessage{topic: topic, payload: data}
}

func column(rec record, name string) string {
	row := rec.row()
	for i, h := range csvHeader {
		if h == name {
			return row[i]
		}
	}
	return ""
}

func TestCentralizedTrace(t *testing.T) {
	obs := &observer{traces: make(map[string]*trace)}
	obs.track("t1")

	obs.onBid(nil, msg(t, protocol.TopicBids, protocol.BidPayload{TaskID: "t1", ClusterID: "rpi-1", Score: 900, ImageCached: true}))
	obs.onBid(nil, msg(t, protocol.TopicBids, protocol.BidPayload{TaskID: "t1", ClusterID: "rpi-2", Score: 500}))
	obs.onExecute(nil, msg(t, protocol.TopicExecute("rpi-1"), protocol.TaskCFP{TaskID: "t1"}))
	obs.onAck(nil, msg(t, protocol.TopicAck, protocol.AckPayload{TaskID: "t1", ClusterID: "rpi-1", Status: protocol.AckStatusResigned}))
	obs.onExecute(nil, msg(t, protocol.TopicExecute("rpi-2"), protocol.TaskCFP{TaskID: "t1"}))
	obs.onAck(nil, msg(t, protocol.TopicAck, protocol.AckPayload{TaskID: "t1", ClusterID: "rpi-2", Status: protocol.AckStatusAccepted}))

	now := time.Now()
	rec := record{
		task:        protocol.TaskCFP{TaskID: "t1"},
		submittedAt: now.Add(-time.Second),
		doneAt:      now,
		result:      protocol.TaskResult{TaskID: "t1", ClusterID: "rpi-2", Status: protocol.TaskStatusSucceeded},
		trace:       *obs.traces["t1"],
	}
	want := map[string]string{"cluster": "rpi-2", "bids": "2", "dispatches": "2", "resignations": "1", "image_cached": "false"}
	for k, v := range want {
		if got := column(rec, k); got != v {
			t.Errorf("%s = %q, want %q", k, got, v)
		}
	}
}

func TestDistributedTrace(t *testing.T) {
	obs := &observer{traces: make(map[string]*trace)}
	obs.track("t1")
	board := func(ev protocol.BoardEvent) { obs.onBoardEvent(nil, msg(t, protocol.TopicBoardEvents, ev)) }

	board(protocol.BoardEvent{Type: protocol.EventBidUpdate, SenderClusterID: "rpi-1",
		UpdatedBids: map[string]protocol.BidUpdate{"t1": {Attempt: 1, Score: 600}}})
	board(protocol.BoardEvent{Type: protocol.EventBidUpdate, SenderClusterID: "rpi-2",
		UpdatedBids: map[string]protocol.BidUpdate{"t1": {Attempt: 1, Score: 700}}})
	// rpi-2 fills up with another task and withdraws, then bids again with the image cached
	board(protocol.BoardEvent{Type: protocol.EventTaskTaken, SenderClusterID: "rpi-2", TaskID: "other",
		UpdatedBids: map[string]protocol.BidUpdate{"t1": {Attempt: 1, Withdraw: true}}})
	board(protocol.BoardEvent{Type: protocol.EventTaskCompleted, SenderClusterID: "rpi-2", TaskID: "other",
		UpdatedBids: map[string]protocol.BidUpdate{"t1": {Attempt: 1, Score: 900, ImageCached: true}}})
	// collision: both claim, rpi-2 has the better score and runs the task
	board(protocol.BoardEvent{Type: protocol.EventTaskTaken, SenderClusterID: "rpi-1", TaskID: "t1", Attempt: 1, ClaimScore: 600})
	board(protocol.BoardEvent{Type: protocol.EventTaskTaken, SenderClusterID: "rpi-2", TaskID: "t1", Attempt: 1, ClaimScore: 900, ClaimImageCached: true})

	now := time.Now()
	rec := record{
		task:        protocol.TaskCFP{TaskID: "t1"},
		submittedAt: now.Add(-time.Second),
		doneAt:      now,
		result:      protocol.TaskResult{TaskID: "t1", ClusterID: "rpi-2", Status: protocol.TaskStatusSucceeded},
		trace:       *obs.traces["t1"],
	}
	want := map[string]string{"cluster": "rpi-2", "bids": "2", "dispatches": "2", "resignations": "1", "image_cached": "true"}
	for k, v := range want {
		if got := column(rec, k); got != v {
			t.Errorf("%s = %q, want %q", k, got, v)
		}
	}
	if column(rec, "ack_at") == "" {
		t.Error("ack_at is empty, TASK_TAKEN should set it")
	}
}

func TestDistributedExpiredTaskCountsAllClaims(t *testing.T) {
	obs := &observer{traces: make(map[string]*trace)}
	obs.track("t1")
	obs.onBoardEvent(nil, msg(t, protocol.TopicBoardEvents, protocol.BoardEvent{
		Type: protocol.EventTaskTaken, SenderClusterID: "rpi-1", TaskID: "t1", Attempt: 1, ClaimScore: 600}))

	rec := record{task: protocol.TaskCFP{TaskID: "t1"}, submittedAt: time.Now(), doneAt: time.Now(), httpStatus: 503,
		trace: *obs.traces["t1"]}
	if got := column(rec, "resignations"); got != "1" {
		t.Errorf("resignations = %q, want 1", got)
	}
}

func TestDoubleExecutionIsCounted(t *testing.T) {
	obs := &observer{traces: make(map[string]*trace)}
	obs.track("t1")
	board := func(ev protocol.BoardEvent) { obs.onBoardEvent(nil, msg(t, protocol.TopicBoardEvents, ev)) }

	done := protocol.BoardEvent{Type: protocol.EventTaskCompleted, EventID: "rpi-1-1", SenderClusterID: "rpi-1", TaskID: "t1", Attempt: 1}
	board(done)
	board(done) // QoS 1 redelivery of the same event
	board(protocol.BoardEvent{Type: protocol.EventTaskCompleted, EventID: "rpi-2-7", SenderClusterID: "rpi-2", TaskID: "t1", Attempt: 1})

	rec := record{task: protocol.TaskCFP{TaskID: "t1"}, submittedAt: time.Now(), doneAt: time.Now(), httpStatus: 200,
		result: protocol.TaskResult{TaskID: "t1", ClusterID: "rpi-1", Status: protocol.TaskStatusSucceeded},
		trace:  *obs.traces["t1"]}
	if got := column(rec, "executions"); got != "2" {
		t.Errorf("executions = %q, want 2", got)
	}
	if s := summary("x", []record{rec}, 0, 0); !strings.Contains(s, "double_executions=1") {
		t.Errorf("summary does not report the double execution: %s", s)
	}
}

func TestCentralizedExecutionFromAck(t *testing.T) {
	obs := &observer{traces: make(map[string]*trace)}
	obs.track("t1")
	obs.onAck(nil, msg(t, protocol.TopicAck, protocol.AckPayload{TaskID: "t1", ClusterID: "rpi-1", Status: protocol.AckStatusResigned}))
	obs.onAck(nil, msg(t, protocol.TopicAck, protocol.AckPayload{TaskID: "t1", ClusterID: "rpi-2", Status: protocol.AckStatusAccepted}))
	rec := record{task: protocol.TaskCFP{TaskID: "t1"}, submittedAt: time.Now(), doneAt: time.Now(), trace: *obs.traces["t1"]}
	if got := column(rec, "executions"); got != "1" {
		t.Errorf("executions = %q, want 1", got)
	}
}

func TestPercentile(t *testing.T) {
	v := []int64{50, 10, 40, 20, 30}
	if p := percentile(v, 50); p != 30 {
		t.Errorf("median = %d, want 30", p)
	}
	if p := percentile(v, 95); p != 50 {
		t.Errorf("p95 = %d, want 50", p)
	}
	if p := percentile(nil, 50); p != 0 {
		t.Errorf("empty = %d", p)
	}
}

func TestAppendRefusesOldHeader(t *testing.T) {
	path := filepath.Join(t.TempDir(), "old.csv")
	old := "label,task_id,image,submitted_at,total_ms,ack_ms,pod_ms,http_status,status,cluster,image_cached,bids,dispatches,resignations,ack_at,done_at,error\n"
	if err := os.WriteFile(path, []byte(old), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := writeCSV(path, nil); err == nil {
		t.Fatal("expected an error for a CSV with the old columns")
	}

	fresh := filepath.Join(t.TempDir(), "new.csv")
	if err := writeCSV(fresh, nil); err != nil {
		t.Fatal(err)
	}
	if err := writeCSV(fresh, nil); err != nil {
		t.Fatalf("appending to a file with the current header failed: %v", err)
	}
}

func TestSummaryCountsMessagesAndClusters(t *testing.T) {
	ok := func(cluster string) record {
		return record{httpStatus: 200, result: protocol.TaskResult{ClusterID: cluster, Status: protocol.TaskStatusSucceeded}}
	}
	records := []record{ok("rpi-2"), ok("rpi-1"), ok("rpi-2"), {err: "connection reset"}}
	s := summary("x", records, 30, 45)
	for _, want := range []string{"succeeded=3/4", "mqtt_msgs_per_task=7.5", "mqtt_delivered_per_task=11.2", "clusters=rpi-1:1,rpi-2:2"} {
		if !strings.Contains(s, want) {
			t.Errorf("summary has no %q: %s", want, s)
		}
	}
}

func TestCompletedCountsOnlySuccessfulResults(t *testing.T) {
	obs := &observer{traces: map[string]*trace{}}
	obs.track("t1")
	obs.onResult(nil, msg(t, protocol.TopicResults, protocol.TaskResult{TaskID: "t1", Status: protocol.TaskStatusTimeout}))
	obs.onResult(nil, msg(t, protocol.TopicResults, protocol.TaskResult{TaskID: "t1-r2", Status: protocol.TaskStatusSucceeded}))
	if got := obs.traces["t1"].completed; got != 1 {
		t.Errorf("completed = %d, want 1", got)
	}
}

func TestMessageCounter(t *testing.T) {
	tests := []struct {
		name                 string
		topics               map[string]int
		published, delivered int
	}{
		{"centralized", map[string]int{
			protocol.TopicCFP: 1, protocol.TopicBids: 3, protocol.TopicExecute("rpi-1"): 1, protocol.TopicAck: 1, protocol.TopicResults: 1,
		}, 7, 9},
		{"distributed", map[string]int{protocol.TopicBoardEvents: 6, protocol.TopicResults: 1}, 7, 18},
	}
	for _, tt := range tests {
		c := &messageCounter{topics: tt.topics}
		if p, d := c.totals(3); p != tt.published || d != tt.delivered {
			t.Errorf("%s: published=%d delivered=%d, want %d and %d", tt.name, p, d, tt.published, tt.delivered)
		}
	}
}

func TestTaskGoesToNextAgentWhenOneIsDown(t *testing.T) {
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		json.NewEncoder(w).Encode(protocol.TaskResult{TaskID: "t1", ClusterID: "rpi-1", Status: protocol.TaskStatusSucceeded})
	}))
	defer up.Close()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	down := "http://" + l.Addr().String()
	l.Close()

	rec, target := submitToAny(http.DefaultClient, []string{down, up.URL}, 0, protocol.TaskCFP{TaskID: "t1"}, "x")
	if target != up.URL || rec.httpStatus != 200 || rec.result.ClusterID != "rpi-1" {
		t.Errorf("task not sent to the working agent: target %s, HTTP %d, %s", target, rec.httpStatus, rec.err)
	}
}

func TestResignationsWithDoubleExecutionAndBrokenResponse(t *testing.T) {
	board := func(obs *observer, ev protocol.BoardEvent) {
		obs.onBoardEvent(nil, msg(t, protocol.TopicBoardEvents, ev))
	}

	// both clusters claimed and both ran the task: no resignation
	obs := &observer{traces: make(map[string]*trace)}
	obs.track("t1")
	board(obs, protocol.BoardEvent{Type: protocol.EventTaskTaken, SenderClusterID: "rpi-1", TaskID: "t1", Attempt: 1, ClaimScore: 600})
	board(obs, protocol.BoardEvent{Type: protocol.EventTaskTaken, SenderClusterID: "rpi-2", TaskID: "t1", Attempt: 1, ClaimScore: 900})
	board(obs, protocol.BoardEvent{Type: protocol.EventTaskCompleted, SenderClusterID: "rpi-1", TaskID: "t1", EventID: "e1"})
	board(obs, protocol.BoardEvent{Type: protocol.EventTaskCompleted, SenderClusterID: "rpi-2", TaskID: "t1", EventID: "e2"})
	rec := record{task: protocol.TaskCFP{TaskID: "t1"}, submittedAt: time.Now(), doneAt: time.Now(), httpStatus: 200,
		result: protocol.TaskResult{TaskID: "t1", ClusterID: "rpi-2", Status: protocol.TaskStatusSucceeded}, trace: *obs.traces["t1"]}
	if got := column(rec, "resignations"); got != "0" {
		t.Errorf("double execution: resignations = %q, want 0", got)
	}

	// the client lost the connection, but the task ran on the other cluster: no resignation
	obs = &observer{traces: make(map[string]*trace)}
	obs.track("t2")
	board(obs, protocol.BoardEvent{Type: protocol.EventTaskTaken, SenderClusterID: "rpi-1", TaskID: "t2", Attempt: 1, ClaimScore: 600})
	board(obs, protocol.BoardEvent{Type: protocol.EventTaskCompleted, SenderClusterID: "rpi-1", TaskID: "t2", EventID: "e3"})
	rec = record{task: protocol.TaskCFP{TaskID: "t2"}, submittedAt: time.Now(), doneAt: time.Now(), err: "EOF", trace: *obs.traces["t2"]}
	if got := column(rec, "resignations"); got != "0" {
		t.Errorf("broken response: resignations = %q, want 0", got)
	}
}
