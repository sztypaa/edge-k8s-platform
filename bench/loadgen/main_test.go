package main

import (
	"encoding/json"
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
