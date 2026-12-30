package rainstorm

import (
	"bufio"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// Exactly-once execution for operator tasks.
//
// Every input tuple goes through the same four steps, in this order:
//
//  1. Process it. Outputs are collected, not sent.
//  2. Deliver the outputs downstream and wait for each ACK.
//  3. Append the input tuple to this task's write-ahead log in HyDFS and wait
//     for HyDFS to confirm the write.
//  4. ACK the tuple upstream.
//
// A crash before step 3 completes leaves the tuple un-ACKed, so upstream sends
// it again. Reprocessing it emits outputs with the same IDs, and downstream
// drops them as duplicates. A crash after step 3 is covered by the log: the
// restarted task replays it through the operator, which rebuilds in-memory
// state such as running counts as well as the set of IDs already handled.
//
// This requires operators to be deterministic: the same inputs in the same
// order must produce the same outputs with the same IDs.
//
// The guarantee covers operator task crashes. It does not cover losing the
// leader, a source task, or the node that holds the log. See the README.

const (
	// retryBudget bounds how long a task retries a peer or HyDFS before giving
	// up. Giving up exits non-zero, so the leader restarts the task, which then
	// recovers from its log. It never drops the tuple.
	retryBudget = 90 * time.Second

	ackTimeout     = 10 * time.Second
	dialTimeout    = 2 * time.Second
	maxCommitBatch = 64
	commitQueueLen = 256
	exitGrace      = 2 * time.Second
)

// logRecord is one entry in a task's write-ahead log.
type logRecord struct {
	Tuple    *Tuple `json:"tuple,omitempty"`
	Finished bool   `json:"finished,omitempty"` // The task delivered everything and is done.
}

// durableLog is a task's write-ahead log. append returns only once the records
// are stored.
type durableLog interface {
	append(records []logRecord) error
	load() ([]logRecord, error)
}

// exactlyOnceConfig is everything a task needs to run in exactly-once mode.
type exactlyOnceConfig struct {
	taskID     string
	port       int
	numSources int    // Upstream tasks. Each sends exactly one distinct EOF.
	outputFile string // Sink stage only: local file for the committed output.
	log        durableLog
	downstream *reliableSender // nil for the sink stage.

	// publish copies the committed output elsewhere (HyDFS). Best effort.
	publish func(lines []string) error
}

// pending is a tuple that has been processed but not yet committed.
type pending struct {
	tuple   Tuple
	outputs []Tuple
	done    chan struct{} // Closed once the tuple is durable and may be ACKed.
}

type exactlyOnceTask struct {
	cfg exactlyOnceConfig
	op  UserOperation

	mu    sync.Mutex               // Guards seen and op, and fixes the commit order.
	seen  map[string]chan struct{} // Tuple ID -> closed once durable.
	queue chan *pending

	committedEOFs int // Owned by restore, then by the commit loop.
	finished      bool
	sinkLines     []string
	sinkFile      *os.File

	processed atomic.Int64
	acks      sync.WaitGroup
}

func newExactlyOnceTask(op UserOperation, cfg exactlyOnceConfig) *exactlyOnceTask {
	return &exactlyOnceTask{
		cfg:   cfg,
		op:    op,
		seen:  make(map[string]chan struct{}),
		queue: make(chan *pending, commitQueueLen),
	}
}

// run recovers any previous state, processes the stream to completion, and
// returns. An error means the task could not make progress without risking loss
// or duplication, and should be restarted.
func (x *exactlyOnceTask) run() error {
	if err := x.restore(); err != nil {
		return fmt.Errorf("recovery: %w", err)
	}
	if x.finished {
		log.Printf("[EO] %s already finished before the restart", x.cfg.taskID)
		return nil
	}

	// Listen only after recovery, so no tuple is judged against partial state.
	ln, err := net.Listen("tcp", fmt.Sprintf(":%d", x.cfg.port))
	if err != nil {
		return err
	}
	defer ln.Close()
	go x.acceptLoop(ln)

	if err := x.commitLoop(); err != nil {
		return err
	}
	x.waitForAcks()
	return nil
}

// restore rebuilds operator state by replaying the log. Outputs are not sent
// again: a tuple is logged only after its outputs were ACKed downstream.
func (x *exactlyOnceTask) restore() error {
	records, err := x.cfg.log.load()
	if err != nil {
		return err
	}
	if err := x.openSink(); err != nil {
		return err
	}

	closed := make(chan struct{})
	close(closed)

	for _, rec := range records {
		if rec.Finished {
			x.finished = true
			continue
		}
		// A retried append can store a record twice. Only the first one counts.
		if rec.Tuple == nil || x.seen[rec.Tuple.ID] != nil {
			continue
		}
		x.seen[rec.Tuple.ID] = closed
		if rec.Tuple.IsEOF {
			x.committedEOFs++
			continue
		}
		outputs := x.process(*rec.Tuple)
		x.processed.Add(1)
		if x.cfg.downstream == nil {
			if err := x.writeSink(outputs); err != nil {
				return err
			}
		}
	}
	if x.finished && x.sinkFile != nil {
		// The output was committed before the restart. Drop the copy just rebuilt.
		x.sinkFile.Close()
		return os.Remove(x.partialPath())
	}
	if len(records) > 0 {
		log.Printf("[EO] %s replayed %d tuples and %d EOFs from its log",
			x.cfg.taskID, x.processed.Load(), x.committedEOFs)
	}
	return nil
}

// process runs one tuple through the operator and returns what it emitted.
// EOF is handled by the framework, so EOFs forwarded by the operator are dropped.
func (x *exactlyOnceTask) process(t Tuple) []Tuple {
	var outputs []Tuple
	used := make(map[string]bool)
	x.op.Process(t, func(out Tuple) {
		if out.IsEOF {
			return
		}
		out.Type = "tuple"
		// Downstream deduplicates by ID, so two outputs of one input need
		// different IDs. The suffix is stable because operators are deterministic.
		if used[out.ID] {
			out.ID = fmt.Sprintf("%s#%d", out.ID, len(outputs))
		}
		used[out.ID] = true
		outputs = append(outputs, out)
	})
	return outputs
}

func (x *exactlyOnceTask) acceptLoop(ln net.Listener) {
	for {
		conn, err := ln.Accept()
		if errors.Is(err, net.ErrClosed) {
			return
		}
		if err != nil {
			log.Printf("[EO] accept: %v", err)
			continue
		}
		go x.serve(conn)
	}
}

func (x *exactlyOnceTask) serve(conn net.Conn) {
	defer conn.Close()
	dec, enc := json.NewDecoder(conn), json.NewEncoder(conn)
	for {
		var t Tuple
		if err := dec.Decode(&t); err != nil {
			return
		}
		if t.Type != "tuple" {
			continue
		}
		x.acks.Add(1)
		x.accept(t)
		err := enc.Encode(Tuple{Type: "ack", ID: t.ID})
		x.acks.Done()
		if err != nil {
			return
		}
	}
}

// accept processes a tuple once and returns when it is safe to ACK. A duplicate
// waits for the original: an ACK must never get ahead of the log.
func (x *exactlyOnceTask) accept(t Tuple) {
	x.mu.Lock()
	if done, ok := x.seen[t.ID]; ok {
		x.mu.Unlock()
		<-done
		return
	}
	p := &pending{tuple: t, done: make(chan struct{})}
	x.seen[t.ID] = p.done
	if !t.IsEOF {
		p.outputs = x.process(t)
	}
	// Enqueue under the lock so the log order matches the processing order.
	x.queue <- p
	x.mu.Unlock()
	<-p.done
}

// commitLoop makes processed tuples durable, in order, until every upstream task
// has sent its EOF. Tuples that queue up while an append is in flight share the
// next append.
func (x *exactlyOnceTask) commitLoop() error {
	for x.committedEOFs < x.cfg.numSources {
		batch := []*pending{<-x.queue}
	drain:
		for len(batch) < maxCommitBatch {
			select {
			case p := <-x.queue:
				batch = append(batch, p)
			default:
				break drain
			}
		}
		if err := x.commit(batch); err != nil {
			return err
		}
	}
	// Upstream sends its EOF only after all of its data is ACKed, so at this
	// point every input tuple is durable and delivered.
	return x.finish()
}

func (x *exactlyOnceTask) commit(batch []*pending) error {
	records := make([]logRecord, 0, len(batch))
	for _, p := range batch {
		if err := x.deliver(p.outputs); err != nil {
			return err
		}
		records = append(records, logRecord{Tuple: &p.tuple})
	}
	if err := x.cfg.log.append(records); err != nil {
		return fmt.Errorf("write-ahead log: %w", err)
	}
	for _, p := range batch {
		if p.tuple.IsEOF {
			x.committedEOFs++
		} else {
			x.processed.Add(1)
		}
		close(p.done)
	}
	return nil
}

// finish flushes the operator, passes the EOF on, and commits sink output. A
// crash anywhere in here is safe to repeat: outputs keep their IDs and the
// output file is replaced as a whole.
func (x *exactlyOnceTask) finish() error {
	eof := Tuple{
		Type:  "tuple",
		Key:   "EOF",
		Value: "end-of-stream",
		ID:    x.cfg.taskID + "-eof",
		IsEOF: true,
	}
	log.Printf("[EO] %s received all %d EOFs, flushing", x.cfg.taskID, x.cfg.numSources)
	if err := x.deliver(x.process(eof)); err != nil {
		return err
	}
	if x.cfg.downstream != nil {
		if err := x.cfg.downstream.broadcast(eof); err != nil {
			return err
		}
	}
	if err := x.commitSink(); err != nil {
		return err
	}
	return x.cfg.log.append([]logRecord{{Finished: true}})
}

func (x *exactlyOnceTask) deliver(outputs []Tuple) error {
	if x.cfg.downstream == nil {
		return x.writeSink(outputs)
	}
	for _, t := range outputs {
		if err := x.cfg.downstream.send(t); err != nil {
			return err
		}
	}
	return nil
}

// The sink writes to a .partial file and renames it when the task finishes, so a
// task killed halfway never leaves behind something that looks like output.
func (x *exactlyOnceTask) partialPath() string { return x.cfg.outputFile + ".partial" }

func (x *exactlyOnceTask) openSink() error {
	if x.cfg.downstream != nil || x.cfg.outputFile == "" {
		return nil
	}
	if err := os.MkdirAll(filepath.Dir(x.cfg.outputFile), 0755); err != nil {
		return err
	}
	f, err := os.Create(x.partialPath())
	x.sinkFile = f
	return err
}

func (x *exactlyOnceTask) writeSink(outputs []Tuple) error {
	for _, t := range outputs {
		line := fmt.Sprintf("%v", t.Value)
		fmt.Printf("output: %s\n", line)
		x.sinkLines = append(x.sinkLines, line)
		if x.sinkFile != nil {
			if _, err := x.sinkFile.WriteString(line + "\n"); err != nil {
				return err
			}
		}
	}
	return nil
}

func (x *exactlyOnceTask) commitSink() error {
	if x.sinkFile != nil {
		if err := x.sinkFile.Sync(); err != nil {
			return err
		}
		if err := x.sinkFile.Close(); err != nil {
			return err
		}
		if err := os.Rename(x.partialPath(), x.cfg.outputFile); err != nil {
			return err
		}
	}
	if x.cfg.publish != nil && len(x.sinkLines) > 0 {
		if err := x.cfg.publish(x.sinkLines); err != nil {
			log.Printf("[EO] %s could not copy its output to HyDFS: %v", x.cfg.taskID, err)
		}
	}
	return nil
}

// waitForAcks lets handlers finish writing their last ACKs. An ACK lost here is
// harmless: the sender asks the leader and learns that this task completed.
func (x *exactlyOnceTask) waitForAcks() {
	done := make(chan struct{})
	go func() {
		x.acks.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(exitGrace):
	}
}

// ─── Sending ─────────────────────────────────────────────────────────────────

// stageLocation is where a stage's tasks currently run. completed marks tasks
// that finished: they already hold every tuple and EOF addressed to them.
type stageLocation struct {
	addrs     []string
	completed []bool
}

// reliableSender delivers tuples to the tasks of one stage and waits for each
// ACK. A partition keeps its index for the whole job, so a tuple always maps to
// the same task even after that task restarts somewhere else. It is not safe for
// concurrent use.
type reliableSender struct {
	peers  []*peer
	locate func() (stageLocation, error) // Asks the leader. May be nil.
	budget time.Duration
}

func newReliableSender(addrs []string, locate func() (stageLocation, error)) *reliableSender {
	s := &reliableSender{locate: locate, budget: retryBudget}
	for _, addr := range addrs {
		s.peers = append(s.peers, &peer{addr: addr})
	}
	return s
}

// send delivers a tuple to the partition that owns its key.
func (s *reliableSender) send(t Tuple) error {
	return s.sendTo(hashString(t.Key)%len(s.peers), t)
}

// broadcast delivers a tuple to every partition.
func (s *reliableSender) broadcast(t Tuple) error {
	for i := range s.peers {
		if err := s.sendTo(i, t); err != nil {
			return err
		}
	}
	return nil
}

// sendTo retries until the tuple is ACKed. It returns an error rather than
// dropping the tuple.
func (s *reliableSender) sendTo(i int, t Tuple) error {
	deadline := time.Now().Add(s.budget)
	for attempt := 1; ; attempt++ {
		err := s.peers[i].roundTrip(t)
		if err == nil {
			return nil
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("deliver %s to partition %d (%s): %w", t.ID, i, s.peers[i].addr, err)
		}
		time.Sleep(min(time.Duration(attempt)*100*time.Millisecond, 2*time.Second))

		if s.locate == nil {
			continue
		}
		// The task may have moved, or finished without its last ACK reaching us.
		loc, err := s.locate()
		if err != nil {
			continue
		}
		if i < len(loc.completed) && loc.completed[i] {
			return nil
		}
		if i < len(loc.addrs) {
			s.peers[i].setAddr(loc.addrs[i])
		}
	}
}

func (s *reliableSender) close() {
	for _, p := range s.peers {
		p.reset()
	}
}

// peer is a lazily opened connection to one downstream task.
type peer struct {
	addr string
	conn net.Conn
	enc  *json.Encoder
	dec  *json.Decoder
}

func (p *peer) setAddr(addr string) {
	if addr != p.addr {
		p.reset()
		p.addr = addr
	}
}

func (p *peer) reset() {
	if p.conn != nil {
		p.conn.Close()
		p.conn = nil
	}
}

// roundTrip sends one tuple and waits for its ACK. Any failure drops the
// connection, so a late ACK can never be matched to a later tuple.
func (p *peer) roundTrip(t Tuple) (err error) {
	defer func() {
		if err != nil {
			p.reset()
		}
	}()
	if p.conn == nil {
		conn, err := net.DialTimeout("tcp", p.addr, dialTimeout)
		if err != nil {
			return err
		}
		p.conn, p.enc, p.dec = conn, json.NewEncoder(conn), json.NewDecoder(conn)
	}
	if err := p.conn.SetDeadline(time.Now().Add(ackTimeout)); err != nil {
		return err
	}
	if err := p.enc.Encode(t); err != nil {
		return err
	}
	var ack Tuple
	if err := p.dec.Decode(&ack); err != nil {
		return err
	}
	if ack.Type != "ack" || ack.ID != t.ID {
		return fmt.Errorf("expected ack for %s, got %s for %s", t.ID, ack.Type, ack.ID)
	}
	return nil
}

// locateStage asks the leader where a stage's tasks run now.
func locateStage(leaderAddr string, stageID int) (stageLocation, error) {
	conn, err := net.DialTimeout("tcp", leaderAddr, dialTimeout)
	if err != nil {
		return stageLocation{}, err
	}
	defer conn.Close()
	if err := conn.SetDeadline(time.Now().Add(5 * time.Second)); err != nil {
		return stageLocation{}, err
	}
	err = json.NewEncoder(conn).Encode(RainStormMessage{
		Type:    "get_task_location",
		Payload: GetTaskLocationPayload{StageID: stageID},
	})
	if err != nil {
		return stageLocation{}, err
	}
	var resp GetTaskLocationResponse
	if err := json.NewDecoder(conn).Decode(&resp); err != nil {
		return stageLocation{}, err
	}
	return stageLocation{addrs: resp.Addresses, completed: resp.Completed}, nil
}

// ─── Write-ahead log on HyDFS ────────────────────────────────────────────────

// segmentAppends is how many appends go into one log segment. HyDFS rewrites a
// file's whole block index on every append, so appending n times to a single file
// costs O(n^2).
const segmentAppends = 200

// hydfsLog stores a task's log in HyDFS as numbered segments of JSON lines. A new
// segment starts only after the previous one holds data, so there are no gaps.
type hydfsLog struct {
	addr     string
	taskID   string
	clientID string
	budget   time.Duration

	segment int // Segment that the next append goes to.
	appends int // Appends made to it so far.
}

func newHyDFSLog(addr, taskID string) *hydfsLog {
	return &hydfsLog{addr: addr, taskID: taskID, clientID: "wal-" + taskID, budget: retryBudget}
}

func (l *hydfsLog) segmentName(i int) string {
	return fmt.Sprintf("%s.wal.%04d", l.taskID, i)
}

func (l *hydfsLog) append(records []logRecord) error {
	var b strings.Builder
	enc := json.NewEncoder(&b) // Terminates each record with a newline.
	for _, rec := range records {
		if err := enc.Encode(rec); err != nil {
			return err
		}
	}
	if l.appends == segmentAppends {
		l.segment, l.appends = l.segment+1, 0
	}
	err := retry(l.budget, func() error {
		return hydfsAppendSync(l.addr, l.segmentName(l.segment), l.clientID, b.String())
	})
	if err == nil {
		l.appends++
	}
	return err
}

// load returns every record, or none if the log does not exist yet. An
// unreachable log is an error: treating it as empty would discard state. Later
// appends go to a new segment.
func (l *hydfsLog) load() ([]logRecord, error) {
	var records []logRecord
	for l.segment, l.appends = 0, 0; ; l.segment++ {
		content, err := l.read(l.segmentName(l.segment))
		if err != nil {
			return nil, err
		}
		if content == "" {
			return records, nil
		}
		segment, err := parseLog(content)
		if err != nil {
			return nil, fmt.Errorf("%s: %w", l.segmentName(l.segment), err)
		}
		records = append(records, segment...)
	}
}

// read returns a file's content, or "" if it does not exist.
func (l *hydfsLog) read(filename string) (string, error) {
	var content string
	err := retry(l.budget, func() error {
		data, err := hydfsRequest(l.addr, map[string]interface{}{
			"type":      "get_file",
			"sender":    l.clientID,
			"operation": "get",
			"filename":  filename,
			"timestamp": time.Now().UnixNano(),
		}, "get_file_response")
		if errors.Is(err, errHyDFSNotFound) {
			content = ""
			return nil
		}
		if err != nil {
			return err
		}
		content, _ = data["content"].(string)
		return nil
	})
	return content, err
}

func parseLog(content string) ([]logRecord, error) {
	var records []logRecord
	dec := json.NewDecoder(strings.NewReader(content))
	for {
		var rec logRecord
		err := dec.Decode(&rec)
		if err == io.EOF || errors.Is(err, io.ErrUnexpectedEOF) {
			// A cut-off last record was never confirmed, so it was never ACKed.
			return records, nil
		}
		if err != nil {
			return nil, fmt.Errorf("corrupt log after %d records: %w", len(records), err)
		}
		records = append(records, rec)
	}
}

func retry(budget time.Duration, f func() error) error {
	deadline := time.Now().Add(budget)
	for attempt := 1; ; attempt++ {
		err := f()
		if err == nil || time.Now().After(deadline) {
			return err
		}
		time.Sleep(min(time.Duration(attempt)*100*time.Millisecond, 2*time.Second))
	}
}

var errHyDFSNotFound = errors.New("file not found in HyDFS")

// hydfsAppendSync appends content and returns once HyDFS confirms the write.
func hydfsAppendSync(addr, filename, clientID, content string) error {
	_, err := hydfsRequest(addr, map[string]interface{}{
		"type":      "append_file",
		"sender":    clientID,
		"operation": "append",
		"filename":  filename,
		"data": map[string]interface{}{
			"content":   content,
			"client_id": clientID,
			"want_ack":  true,
		},
		"timestamp": time.Now().UnixNano(),
	}, "append_file_response")
	return err
}

// hydfsRequest sends one message to a HyDFS node and returns the data of its reply.
func hydfsRequest(addr string, msg map[string]interface{}, wantType string) (map[string]interface{}, error) {
	conn, err := net.DialTimeout("tcp", addr, dialTimeout)
	if err != nil {
		return nil, err
	}
	defer conn.Close()
	if err := conn.SetDeadline(time.Now().Add(ackTimeout)); err != nil {
		return nil, err
	}
	if err := json.NewEncoder(conn).Encode(msg); err != nil {
		return nil, err
	}
	var resp struct {
		Type string                 `json:"type"`
		Data map[string]interface{} `json:"data"`
	}
	if err := json.NewDecoder(bufio.NewReader(conn)).Decode(&resp); err != nil {
		return nil, err
	}
	if resp.Type != wantType {
		if notFound, _ := resp.Data["not_found"].(bool); notFound {
			return nil, errHyDFSNotFound
		}
		return nil, fmt.Errorf("hydfs replied %q: %v", resp.Type, resp.Data["message"])
	}
	return resp.Data, nil
}
