package tests

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	mqtt "github.com/eclipse/paho.mqtt.golang"
	"k8s-mqtt-agent/pkg/protocol"
)

// Integration tests for the distributed agents (DRAB) running on the real clusters.
// They are skipped unless DRAB_AGENTS lists the HTTP addresses of the agents, e.g.:
//
//	DRAB_AGENTS=http://192.168.1.100:8080,http://192.168.1.110:8080 \
//	MQTT_BROKER=tcp://192.168.1.120:1883 go test -count=1 -v -run DRAB ./tests

type boardObserver struct {
	client mqtt.Client

	mu        sync.Mutex
	events    []protocol.BoardEvent
	completed map[string][]string // task ID -> clusters that sent TASK_COMPLETED
}

func newBoardObserver(t *testing.T) *boardObserver {
	t.Helper()
	o := &boardObserver{completed: make(map[string][]string)}

	opts := mqtt.NewClientOptions().
		AddBroker(getEnv("MQTT_BROKER", protocol.DefaultMQTTBroker)).
		SetUsername(getEnv("MQTT_USER", protocol.DefaultMQTTUser)).
		SetPassword(getEnv("MQTT_PASS", protocol.DefaultMQTTPass)).
		SetClientID(fmt.Sprintf("drab-test-observer-%d", time.Now().UnixNano()%100000)).
		SetConnectTimeout(5 * time.Second)
	o.client = mqtt.NewClient(opts)
	if token := o.client.Connect(); token.Wait() && token.Error() != nil {
		t.Fatalf("MQTT observer cannot connect: %v", token.Error())
	}
	t.Cleanup(func() { o.client.Disconnect(250) })

	token := o.client.Subscribe(protocol.TopicBoardEvents, protocol.MQTTQoS, func(_ mqtt.Client, msg mqtt.Message) {
		var ev protocol.BoardEvent
		if json.Unmarshal(msg.Payload(), &ev) != nil {
			return
		}
		o.mu.Lock()
		defer o.mu.Unlock()
		o.events = append(o.events, ev)
		if ev.Type == protocol.EventTaskCompleted {
			o.completed[ev.TaskID] = append(o.completed[ev.TaskID], ev.SenderClusterID)
		}
	})
	if token.Wait() && token.Error() != nil {
		t.Fatalf("subscribe %s: %v", protocol.TopicBoardEvents, token.Error())
	}
	return o
}

func (o *boardObserver) eventCount() int {
	o.mu.Lock()
	defer o.mu.Unlock()
	return len(o.events)
}

func (o *boardObserver) completedBy(taskID string) []string {
	o.mu.Lock()
	defer o.mu.Unlock()
	return append([]string(nil), o.completed[taskID]...)
}

func drabAgents(t *testing.T) []string {
	t.Helper()
	raw := getEnv("DRAB_AGENTS", "")
	if raw == "" {
		t.Skip("DRAB_AGENTS not set, skipping distributed agent integration test")
	}
	var agents []string
	for _, a := range strings.Split(raw, ",") {
		if a = strings.TrimRight(strings.TrimSpace(a), "/"); a != "" {
			agents = append(agents, a)
		}
	}
	return agents
}

type drabResponse struct {
	status int
	result protocol.TaskResult
	body   string
}

func submitToAgent(ctx context.Context, agent string, task TaskCFP) (drabResponse, error) {
	body, _ := json.Marshal(task)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, agent+protocol.EndpointSubmit, bytes.NewReader(body))
	if err != nil {
		return drabResponse{}, err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return drabResponse{}, err
	}
	defer resp.Body.Close()
	data, _ := io.ReadAll(resp.Body)
	out := drabResponse{status: resp.StatusCode, body: strings.TrimSpace(string(data))}
	if resp.StatusCode == http.StatusOK {
		if err := json.Unmarshal(data, &out.result); err != nil {
			return out, fmt.Errorf("invalid response %q: %w", out.body, err)
		}
	}
	return out, nil
}

func drabTask(prefix string, i int, cpu int64, sleep string) TaskCFP {
	return TaskCFP{
		TaskID:      fmt.Sprintf("%s-%d-%d", prefix, time.Now().UnixMilli(), i),
		Image:       protocol.DefaultTaskImage,
		Command:     []string{"sh", "-c", "sleep " + sleep},
		MinCPUMilli: cpu,
		MinMemMiB:   64,
	}
}

func TestDRABNoTrafficWhenIdle(t *testing.T) {
	drabAgents(t)
	o := newBoardObserver(t)

	time.Sleep(5 * time.Second)
	if n := o.eventCount(); n != 0 {
		t.Fatalf("expected no board events without tasks, got %d (is a benchmark running?)", n)
	}
}

func TestDRABEveryAgentAcceptsTasks(t *testing.T) {
	agents := drabAgents(t)
	o := newBoardObserver(t)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()

	for i, agent := range agents {
		task := drabTask("drab-single", i, 200, "1")
		resp, err := submitToAgent(ctx, agent, task)
		if err != nil {
			t.Fatalf("%s: %v", agent, err)
		}
		if resp.status != http.StatusOK || resp.result.Status != protocol.TaskStatusSucceeded {
			t.Fatalf("%s: HTTP %d, status %q, body %s", agent, resp.status, resp.result.Status, resp.body)
		}
		time.Sleep(500 * time.Millisecond)
		if by := o.completedBy(task.TaskID); len(by) != 1 {
			t.Errorf("%s: TASK_COMPLETED sent by %v, want exactly one cluster", task.TaskID, by)
		}
		t.Logf("%s -> %s ran on %s in %dms", agent, task.TaskID, resp.result.ClusterID, resp.result.DurationMs)
	}
}

// Many tasks at once, sent to all agents: every task has to run exactly once,
// tasks that do not fit wait in the queue instead of being rejected.
func TestDRABBurstRunsEveryTaskExactlyOnce(t *testing.T) {
	agents := drabAgents(t)
	o := newBoardObserver(t)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()

	const tasks = 8
	cpu := int64(envInt(t, "DRAB_BURST_CPU", 1500))

	var wg sync.WaitGroup
	responses := make([]drabResponse, tasks)
	errs := make([]error, tasks)
	ids := make([]string, tasks)
	for i := 0; i < tasks; i++ {
		task := drabTask("drab-burst", i, cpu, "3")
		ids[i] = task.TaskID
		wg.Add(1)
		go func(i int, agent string) {
			defer wg.Done()
			responses[i], errs[i] = submitToAgent(ctx, agent, task)
		}(i, agents[i%len(agents)])
	}
	wg.Wait()
	time.Sleep(time.Second)

	perCluster := map[string]int{}
	for i := range ids {
		if errs[i] != nil {
			t.Errorf("%s: %v", ids[i], errs[i])
			continue
		}
		by := o.completedBy(ids[i])
		switch {
		case responses[i].status == http.StatusOK:
			if len(by) != 1 {
				t.Errorf("%s: TASK_COMPLETED sent by %v, want exactly one cluster", ids[i], by)
			}
			perCluster[responses[i].result.ClusterID]++
		case len(by) > 0:
			t.Errorf("%s: HTTP %d but the task ran on %v", ids[i], responses[i].status, by)
		default:
			t.Logf("%s: HTTP %d %s (queue timeout)", ids[i], responses[i].status, responses[i].body)
		}
	}
	t.Logf("tasks per cluster: %v", perCluster)
	if len(perCluster) == 0 {
		t.Error("no task finished with HTTP 200")
	}
}

func envInt(t *testing.T, key string, fallback int) int {
	t.Helper()
	raw := getEnv(key, "")
	if raw == "" {
		return fallback
	}
	var v int
	if _, err := fmt.Sscanf(raw, "%d", &v); err != nil {
		t.Fatalf("%s=%q is not a number", key, raw)
	}
	return v
}
