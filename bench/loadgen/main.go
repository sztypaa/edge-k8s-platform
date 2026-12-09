package main

import (
	"bytes"
	"encoding/csv"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"log"
	"math"
	"math/rand"
	"net/http"
	"os"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"k8s-mqtt-agent/pkg/protocol"

	mqtt "github.com/eclipse/paho.mqtt.golang"
)

var (
	reauctionSuffix = regexp.MustCompile(`-r\d+$`)
	validLabel      = regexp.MustCompile(`^[a-z0-9]([a-z0-9-]{0,30}[a-z0-9])?$`)
)

type trace struct {
	bids         []protocol.BidPayload
	dispatches   []string
	resignations int
	ackCluster   string
	ackAt        time.Time
	bestClaim    *protocol.BidRecord
	claims       int
	executors    map[string]bool // clusters that ran the task; more than one means double execution
}

func (t *trace) executedOn(clusterID string) {
	if t.executors == nil {
		t.executors = make(map[string]bool)
	}
	t.executors[clusterID] = true
}

type observer struct {
	mu     sync.Mutex
	traces map[string]*trace
	seen   map[string]bool // board event IDs, a QoS 1 redelivery is counted once
}

func (o *observer) track(taskID string) {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.traces[taskID] = &trace{}
}

func (o *observer) get(taskID string) *trace {
	return o.traces[reauctionSuffix.ReplaceAllString(taskID, "")]
}

func (o *observer) onBid(_ mqtt.Client, msg mqtt.Message) {
	var bid protocol.BidPayload
	if json.Unmarshal(msg.Payload(), &bid) != nil {
		return
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	if t := o.get(bid.TaskID); t != nil {
		t.bids = append(t.bids, bid)
	}
}

func (o *observer) onExecute(_ mqtt.Client, msg mqtt.Message) {
	var task protocol.TaskCFP
	if json.Unmarshal(msg.Payload(), &task) != nil {
		return
	}
	cluster := strings.TrimPrefix(msg.Topic(), protocol.TopicExecute(""))
	o.mu.Lock()
	defer o.mu.Unlock()
	if t := o.get(task.TaskID); t != nil {
		t.dispatches = append(t.dispatches, cluster)
	}
}

func (o *observer) onAck(_ mqtt.Client, msg mqtt.Message) {
	var ack protocol.AckPayload
	if json.Unmarshal(msg.Payload(), &ack) != nil {
		return
	}
	now := time.Now()
	o.mu.Lock()
	defer o.mu.Unlock()
	t := o.get(ack.TaskID)
	if t == nil {
		return
	}
	if ack.Status == protocol.AckStatusAccepted {
		t.ackCluster = ack.ClusterID
		t.ackAt = now
		t.executedOn(ack.ClusterID)
	} else {
		t.resignations++
	}
}

func (o *observer) onBoardEvent(_ mqtt.Client, msg mqtt.Message) {
	var ev protocol.BoardEvent
	if json.Unmarshal(msg.Payload(), &ev) != nil {
		return
	}
	now := time.Now()
	o.mu.Lock()
	defer o.mu.Unlock()

	if ev.EventID != "" {
		if o.seen == nil {
			o.seen = make(map[string]bool)
		}
		if o.seen[ev.EventID] {
			return
		}
		o.seen[ev.EventID] = true
	}

	if ev.Type == protocol.EventTaskCompleted {
		if t := o.get(ev.TaskID); t != nil {
			t.executedOn(ev.SenderClusterID)
		}
	}

	// A withdrawn bid only means the cluster is full at the moment, so it is not
	// counted as a resignation; the last bid of every cluster is kept.
	for tid, upd := range ev.UpdatedBids {
		t := o.get(tid)
		if t == nil || upd.Withdraw {
			continue
		}
		bid := protocol.BidPayload{
			TaskID:      tid,
			ClusterID:   ev.SenderClusterID,
			ImageCached: upd.ImageCached,
			Score:       upd.Score,
		}
		updated := false
		for i := range t.bids {
			if t.bids[i].ClusterID == ev.SenderClusterID {
				t.bids[i] = bid
				updated = true
				break
			}
		}
		if !updated {
			t.bids = append(t.bids, bid)
		}
	}

	if ev.Type == protocol.EventTaskTaken {
		if t := o.get(ev.TaskID); t != nil {
			t.dispatches = append(t.dispatches, ev.SenderClusterID)
			t.claims++
			cand := protocol.BidRecord{
				ClusterID:   ev.SenderClusterID,
				Attempt:     ev.Attempt,
				Score:       ev.ClaimScore,
				ImageCached: ev.ClaimImageCached,
			}
			if t.bestClaim == nil || ev.Attempt > t.bestClaim.Attempt ||
				(ev.Attempt == t.bestClaim.Attempt && protocol.IsBetterBid(cand, *t.bestClaim)) {
				c := cand
				t.bestClaim = &c
				t.ackCluster = ev.SenderClusterID
				t.ackAt = now
			}
		}
	}
}

type record struct {
	label       string
	task        protocol.TaskCFP
	submittedAt time.Time
	doneAt      time.Time
	httpStatus  int
	result      protocol.TaskResult
	err         string
	trace       trace
}

var csvHeader = []string{
	"label", "task_id", "image", "submitted_at", "total_ms", "ack_ms", "pod_ms", "http_status", "status",
	"cluster", "image_cached", "bids", "dispatches", "resignations", "ack_at", "done_at", "error",
	"executions",
}

func (r record) row() []string {
	var ackMs int64
	ackAt := ""
	if !r.trace.ackAt.IsZero() {
		ackMs = r.trace.ackAt.Sub(r.submittedAt).Milliseconds()
		ackAt = r.trace.ackAt.Format(time.RFC3339Nano)
	}

	cluster := r.result.ClusterID
	if cluster == "" {
		cluster = r.trace.ackCluster
	}

	// In the distributed mode a resignation is a claim (TASK_TAKEN) that did not end
	// with the execution: a lost collision or a claim of an earlier attempt.
	resignations := r.trace.resignations
	if r.trace.claims > 0 {
		resignations = r.trace.claims
		if r.result.Status != "" {
			resignations--
		}
	}

	cached := false
	for _, bid := range r.trace.bids {
		if bid.ClusterID == cluster {
			cached = bid.ImageCached
		}
	}

	return []string{
		r.label,
		r.task.TaskID,
		r.task.Image,
		r.submittedAt.Format(time.RFC3339Nano),
		strconv.FormatInt(r.doneAt.Sub(r.submittedAt).Milliseconds(), 10),
		strconv.FormatInt(ackMs, 10),
		strconv.FormatInt(r.result.DurationMs, 10),
		strconv.Itoa(r.httpStatus),
		r.result.Status,
		cluster,
		strconv.FormatBool(cached),
		strconv.Itoa(len(r.trace.bids)),
		strconv.Itoa(len(r.trace.dispatches)),
		strconv.Itoa(resignations),
		ackAt,
		r.doneAt.Format(time.RFC3339Nano),
		r.err,
		strconv.Itoa(len(r.trace.executors)),
	}
}

func submit(client *http.Client, url string, task protocol.TaskCFP, label string) record {
	rec := record{label: label, task: task, submittedAt: time.Now()}
	body, _ := json.Marshal(task)

	resp, err := client.Post(url+"/submit", "application/json", bytes.NewReader(body))
	rec.doneAt = time.Now()
	if err != nil {
		rec.err = err.Error()
		return rec
	}
	defer resp.Body.Close()
	rec.httpStatus = resp.StatusCode

	data, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != http.StatusOK {
		rec.err = strings.TrimSpace(string(data))
		return rec
	}
	if err := json.Unmarshal(data, &rec.result); err != nil {
		rec.err = "invalid response: " + err.Error()
	}
	return rec
}

func zipfWeights(n int, alpha float64) []float64 {
	weights := make([]float64, n)
	var sum float64
	for k := 1; k <= n; k++ {
		weights[k-1] = 1 / math.Pow(float64(k), alpha)
		sum += weights[k-1]
	}
	for i := range weights {
		weights[i] /= sum
	}
	return weights
}

func pick(rng *rand.Rand, items []string, weights []float64) string {
	x := rng.Float64()
	for i, w := range weights {
		if x < w {
			return items[i]
		}
		x -= w
	}
	return items[len(items)-1]
}

func connectMQTT(broker, user, pass string, obs *observer) (mqtt.Client, error) {
	opts := mqtt.NewClientOptions()
	opts.AddBroker(broker)
	opts.SetUsername(user)
	opts.SetPassword(pass)
	opts.SetClientID(fmt.Sprintf("loadgen-%d", os.Getpid()))

	client := mqtt.NewClient(opts)
	if token := client.Connect(); token.Wait() && token.Error() != nil {
		return nil, token.Error()
	}

	subscriptions := map[string]mqtt.MessageHandler{
		protocol.TopicBids:         obs.onBid,
		protocol.TopicAck:          obs.onAck,
		protocol.TopicExecute("+"): obs.onExecute,
		protocol.TopicBoardEvents:  obs.onBoardEvent,
	}
	for topic, handler := range subscriptions {
		if token := client.Subscribe(topic, protocol.MQTTQoS, handler); token.Wait() && token.Error() != nil {
			client.Disconnect(250)
			return nil, fmt.Errorf("subscribe %s: %w", topic, token.Error())
		}
	}
	return client, nil
}

// checkHeader refuses to append rows to a CSV written by an older loadgen with other columns.
func checkHeader(path string) error {
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()
	header, err := csv.NewReader(f).Read()
	if err != nil {
		return nil
	}
	if strings.Join(header, ",") != strings.Join(csvHeader, ",") {
		return fmt.Errorf("%s has different columns (written by an older loadgen), use a new -out file", path)
	}
	return nil
}

func writeCSV(path string, records []record) error {
	_, statErr := os.Stat(path)
	if statErr == nil {
		if err := checkHeader(path); err != nil {
			return err
		}
	}
	f, err := os.OpenFile(path, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0644)
	if err != nil {
		return err
	}
	defer f.Close()

	w := csv.NewWriter(f)
	if os.IsNotExist(statErr) {
		if err := w.Write(csvHeader); err != nil {
			return err
		}
	}
	for _, r := range records {
		if err := w.Write(r.row()); err != nil {
			return err
		}
	}
	w.Flush()
	return w.Error()
}

func main() {
	dispatcher := flag.String("dispatcher", "http://127.0.0.1:8080", "dispatcher address; for distributed agents a comma separated list, tasks are sent to them in turn")
	broker := flag.String("broker", protocol.DefaultMQTTBroker, "MQTT broker address")
	user := flag.String("user", protocol.DefaultMQTTUser, "MQTT user")
	pass := flag.String("pass", protocol.DefaultMQTTPass, "MQTT password")
	tasks := flag.Int("tasks", 1, "number of tasks to submit")
	rate := flag.Float64("rate", 0.5, "average number of tasks per second (Poisson arrivals)")
	burst := flag.Bool("burst", false, "submit all tasks at once")
	sequential := flag.Bool("sequential", false, "submit the next task only after the previous one finished")
	linger := flag.Duration("linger", 2*time.Second, "how long to keep listening to MQTT after the last response (late events, double executions)")
	images := flag.String("images", "", "comma separated images, the first one is the most popular")
	alpha := flag.Float64("zipf", 0.75, "Zipf exponent for choosing images")
	command := flag.String("cmd", "", "command run in the container, split on spaces")
	cpu := flag.Int64("cpu", protocol.DefaultTaskMinCPUMilli, "min_cpu_milli of every task")
	mem := flag.Int64("mem", protocol.DefaultTaskMinMemMiB, "min_mem_mib of every task")
	seed := flag.Int64("seed", 1, "random seed, the same seed gives the same sequence of tasks")
	label := flag.String("label", "run", "label written to the CSV")
	out := flag.String("out", "results.csv", "CSV file, rows are appended")
	flag.Parse()

	if *images == "" || *command == "" {
		log.Fatal("[FATAL] -images and -cmd are required")
	}
	if *burst && *sequential {
		log.Fatal("[FATAL] -burst and -sequential cannot be used together")
	}
	if !validLabel.MatchString(*label) {
		log.Fatalf("[FATAL] Invalid label %q: it is part of the pod name, use lowercase letters, digits and '-' (max 32 characters)", *label)
	}

	obs := &observer{traces: make(map[string]*trace)}
	mqttClient, err := connectMQTT(*broker, *user, *pass, obs)
	if err != nil {
		log.Fatalf("[FATAL] MQTT connection failed: %v", err)
	}

	imageList := strings.Split(*images, ",")
	weights := zipfWeights(len(imageList), *alpha)
	rng := rand.New(rand.NewSource(*seed))
	httpClient := &http.Client{Timeout: 10 * time.Minute}
	cmd := strings.Fields(*command)
	runID := time.Now().Unix()

	var targets []string
	for _, t := range strings.Split(*dispatcher, ",") {
		if t = strings.TrimRight(strings.TrimSpace(t), "/"); t != "" {
			targets = append(targets, t)
		}
	}
	if len(targets) == 0 {
		log.Fatal("[FATAL] -dispatcher is empty")
	}

	log.Printf("[INFO] Submitting %d tasks to %s (label: %s, burst: %v, sequential: %v)", *tasks, strings.Join(targets, ", "), *label, *burst, *sequential)

	records := make([]record, *tasks)
	var wg sync.WaitGroup
	for i := 0; i < *tasks; i++ {
		task := protocol.TaskCFP{
			TaskID:      fmt.Sprintf("%s-%d-%d", *label, runID, i),
			Image:       pick(rng, imageList, weights),
			Command:     cmd,
			MinCPUMilli: *cpu,
			MinMemMiB:   *mem,
		}
		obs.track(task.TaskID)

		wg.Add(1)
		go func(i int, task protocol.TaskCFP, target string) {
			defer wg.Done()
			records[i] = submit(httpClient, target, task, *label)
			r := records[i]
			log.Printf("[DONE] %s | %s | %s | HTTP %d | %s | %dms %s",
				task.TaskID, target, task.Image, r.httpStatus, r.result.Status, r.doneAt.Sub(r.submittedAt).Milliseconds(), r.err)
		}(i, task, targets[i%len(targets)])

		switch {
		case *sequential:
			wg.Wait()
		case !*burst && i < *tasks-1:
			time.Sleep(time.Duration(rng.ExpFloat64() / *rate * float64(time.Second)))
		}
	}
	wg.Wait()
	time.Sleep(*linger)
	mqttClient.Disconnect(250)

	obs.mu.Lock()
	for i := range records {
		records[i].trace = *obs.traces[records[i].task.TaskID]
	}
	obs.mu.Unlock()

	if err := writeCSV(*out, records); err != nil {
		log.Fatalf("[FATAL] Failed to write %s: %v", *out, err)
	}
	log.Printf("[INFO] Results appended to %s", *out)
	log.Print(summary(*label, records))
}

// summary is one line per run: how many tasks succeeded, response times and double executions.
func summary(label string, records []record) string {
	var totals, acks []int64
	ok, doubled := 0, 0
	for _, r := range records {
		if r.httpStatus == http.StatusOK && r.result.Status == protocol.TaskStatusSucceeded {
			ok++
			totals = append(totals, r.doneAt.Sub(r.submittedAt).Milliseconds())
			if !r.trace.ackAt.IsZero() {
				acks = append(acks, r.trace.ackAt.Sub(r.submittedAt).Milliseconds())
			}
		}
		if len(r.trace.executors) > 1 {
			doubled++
		}
	}
	return fmt.Sprintf("[SUMMARY] label=%s succeeded=%d/%d total_ms_median=%d total_ms_p95=%d ack_ms_median=%d double_executions=%d",
		label, ok, len(records), percentile(totals, 50), percentile(totals, 95), percentile(acks, 50), doubled)
}

func percentile(values []int64, p int) int64 {
	if len(values) == 0 {
		return 0
	}
	sorted := append([]int64(nil), values...)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i] < sorted[j] })
	idx := (p*len(sorted)+99)/100 - 1
	if idx < 0 {
		idx = 0
	}
	return sorted[idx]
}
