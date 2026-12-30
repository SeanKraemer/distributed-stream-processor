package rainstorm

import (
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/SeanKraemer/distributed-stream-processor/pkg/storage"
)

// The tests below run the real operator binaries and kill them with SIGKILL. HyDFS
// is one node: the real block store behind a small server. The leader is a stand-in
// that reports where each stage's tasks run.

type fakeHyDFS struct {
	addr  string
	store *storage.BlockStore

	mu   sync.Mutex
	hold chan struct{} // While non-nil, appends wait here and then fail.
}

func startFakeHyDFS(t *testing.T) *fakeHyDFS {
	h := &fakeHyDFS{store: storage.NewBlockStore(t.TempDir())}
	h.addr = serveJSON(t, func(req map[string]interface{}) interface{} {
		name, _ := req["filename"].(string)
		h.mu.Lock()
		hold := h.hold
		h.mu.Unlock()

		switch req["type"] {
		case "append_file":
			if hold != nil {
				<-hold
				return map[string]interface{}{"type": "error"}
			}
			data := req["data"].(map[string]interface{})
			if err := h.store.AppendFile(name, []byte(data["content"].(string)), data["client_id"].(string)); err != nil {
				return map[string]interface{}{"type": "error", "data": map[string]interface{}{"message": err.Error()}}
			}
			return map[string]interface{}{"type": "append_file_response"}
		case "get_file":
			content, err := h.store.ReadFile(name)
			if err != nil {
				return map[string]interface{}{"type": "error", "data": map[string]interface{}{"not_found": true}}
			}
			return map[string]interface{}{"type": "get_file_response", "data": map[string]interface{}{"content": string(content)}}
		}
		return map[string]interface{}{"type": "error"}
	})
	return h
}

// read returns a file's content, or "" if it does not exist.
func (h *fakeHyDFS) read(name string) string {
	content, _ := h.store.ReadFile(name)
	return string(content)
}

type fakeLeader struct {
	addr string

	mu     sync.Mutex
	stages map[int]GetTaskLocationResponse
}

func startFakeLeader(t *testing.T) *fakeLeader {
	l := &fakeLeader{stages: make(map[int]GetTaskLocationResponse)}
	l.addr = serveJSON(t, func(req map[string]interface{}) interface{} {
		if req["type"] != "get_task_location" {
			return nil
		}
		stage := int(req["payload"].(map[string]interface{})["stage_id"].(float64))
		l.mu.Lock()
		defer l.mu.Unlock()
		return l.stages[stage]
	})
	return l
}

func (l *fakeLeader) set(stage int, addr string, completed bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.stages[stage] = GetTaskLocationResponse{Addresses: []string{addr}, Completed: []bool{completed}}
}

// serveJSON answers every JSON message on a local port with handle's result.
func serveJSON(t *testing.T, handle func(map[string]interface{}) interface{}) string {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { ln.Close() })
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			go func() {
				defer conn.Close()
				dec, enc := json.NewDecoder(conn), json.NewEncoder(conn)
				for {
					var req map[string]interface{}
					if dec.Decode(&req) != nil {
						return
					}
					if resp := handle(req); resp != nil {
						if enc.Encode(resp) != nil {
							return
						}
					}
				}
			}()
		}
	}()
	return ln.Addr().String()
}

func buildOp(t *testing.T, name string) string {
	bin := filepath.Join(t.TempDir(), name)
	cmd := exec.Command("go", "build", "-o", bin, "../../ops/"+name)
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("build %s: %v\n%s", name, err, out)
	}
	return bin
}

func freeAddr(t *testing.T) (addr, port string) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	_, port, _ = net.SplitHostPort(ln.Addr().String())
	return "127.0.0.1:" + port, port
}

type opProcess struct {
	cmd    *exec.Cmd
	exited chan error
}

func startOp(t *testing.T, bin string, args ...string) *opProcess {
	cmd := exec.Command(bin, append([]string{"--exactly-once"}, args...)...)
	if testing.Verbose() {
		cmd.Stderr = os.Stderr
	}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	p := &opProcess{cmd: cmd, exited: make(chan error, 1)}
	go func() { p.exited <- cmd.Wait() }()
	t.Cleanup(func() { cmd.Process.Kill() })
	return p
}

func (p *opProcess) kill(t *testing.T) {
	if err := p.cmd.Process.Kill(); err != nil { // SIGKILL: no chance to flush
		t.Fatal(err)
	}
	<-p.exited
}

func (p *opProcess) wait(t *testing.T) {
	t.Helper()
	select {
	case err := <-p.exited:
		if err != nil {
			t.Fatalf("operator exited with %v", err)
		}
	case <-time.After(20 * time.Second):
		t.Fatal("operator did not finish")
	}
}

func tuple(i int, key string) Tuple {
	return Tuple{Type: "tuple", Key: key, Value: key, ID: fmt.Sprintf("t%d", i)}
}

func eof(id string) Tuple {
	return Tuple{Type: "tuple", Key: "EOF", ID: id, IsEOF: true}
}

func mustSend(t *testing.T, s *reliableSender, tuples ...Tuple) {
	t.Helper()
	for _, tup := range tuples {
		if err := s.send(tup); err != nil {
			t.Fatal(err)
		}
	}
}

// The regression that motivated this file: 20 tuples ACKed, count killed, 10 more
// sent. The old implementation reported 10.
func TestCountSurvivesKill(t *testing.T) {
	bin, hydfs := buildOp(t, "count"), startFakeHyDFS(t)
	addr, port := freeAddr(t)
	out := filepath.Join(t.TempDir(), "out.txt")
	args := []string{"--port=" + port, "--task-id=stage1-task-0", "--num-sources=1",
		"--hydfs-leader=" + hydfs.addr, "--output=" + out}

	p := startOp(t, bin, args...)
	s := newReliableSender([]string{addr}, nil)
	defer s.close()
	for i := 0; i < 20; i++ {
		mustSend(t, s, tuple(i, "STOP"))
	}
	p.kill(t)
	if _, err := os.Stat(out); !os.IsNotExist(err) {
		t.Fatalf("a killed sink left a finished-looking output file (stat: %v)", err)
	}

	p = startOp(t, bin, args...)
	mustSend(t, s, tuple(19, "STOP")) // Upstream may resend its last tuple.
	for i := 20; i < 30; i++ {
		mustSend(t, s, tuple(i, "STOP"))
	}
	mustSend(t, s, eof("src-eof"))
	p.wait(t)

	assertFile(t, out, "STOP,30\n")
}

func TestCountSurvivesRepeatedKills(t *testing.T) {
	bin, hydfs := buildOp(t, "count"), startFakeHyDFS(t)
	addr, port := freeAddr(t)
	out := filepath.Join(t.TempDir(), "out.txt")
	args := []string{"--port=" + port, "--task-id=stage1-task-0", "--num-sources=1",
		"--hydfs-leader=" + hydfs.addr, "--output=" + out}

	p := startOp(t, bin, args...)
	s := newReliableSender([]string{addr}, nil)
	defer s.close()

	const total, kills = 200, 4
	sent := make(chan struct{})
	go func() { // Kill it while tuples are in flight, not between them.
		defer close(sent)
		for i := 0; i < total; i++ {
			if err := s.send(tuple(i, "STOP")); err != nil {
				t.Error(err)
				return
			}
			time.Sleep(5 * time.Millisecond)
		}
	}()
	for i := 0; i < kills; i++ {
		time.Sleep(150 * time.Millisecond)
		p.kill(t)
		p = startOp(t, bin, args...)
	}
	<-sent
	mustSend(t, s, eof("src-eof"))
	p.wait(t)

	assertFile(t, out, fmt.Sprintf("STOP,%d\n", total))
}

// grep feeds count. Killing count mid-stream makes grep find the replacement on
// its new address through the leader.
func TestPipelineSurvivesDownstreamMove(t *testing.T) {
	grep, count := buildOp(t, "grep"), buildOp(t, "count")
	hydfs, leader := startFakeHyDFS(t), startFakeLeader(t)
	grepAddr, grepPort := freeAddr(t)
	countAddr, countPort := freeAddr(t)
	out := filepath.Join(t.TempDir(), "out.txt")
	countArgs := func(port string) []string {
		return []string{"--port=" + port, "--task-id=stage2-task-0", "--num-sources=1",
			"--hydfs-leader=" + hydfs.addr, "--output=" + out}
	}

	leader.set(2, countAddr, false)
	c := startOp(t, count, countArgs(countPort)...)
	g := startOp(t, grep, "--port="+grepPort, "--task-id=stage1-task-0", "--num-sources=2",
		"--hydfs-leader="+hydfs.addr, "--rainstorm-leader="+leader.addr, "--next-stage=2",
		"--targets="+countAddr, "--pattern=STOP")

	s := newReliableSender([]string{grepAddr}, nil)
	defer s.close()
	send := func(from, to int) {
		for i := from; i < to; i++ {
			mustSend(t, s, Tuple{Type: "tuple", Key: "k", Value: "STOP sign", ID: fmt.Sprintf("a%d", i)},
				Tuple{Type: "tuple", Key: "k", Value: "yield", ID: fmt.Sprintf("b%d", i)})
		}
	}
	send(0, 10)
	c.kill(t)
	newAddr, newPort := freeAddr(t)
	leader.set(2, newAddr, false)
	c = startOp(t, count, countArgs(newPort)...)
	send(10, 20)

	// The first EOF must not end the stream while the other source is still sending.
	mustSend(t, s, eof("src-0-eof"))
	send(20, 25)
	mustSend(t, s, eof("src-1-eof"))
	c.wait(t)
	leader.set(2, newAddr, true)
	g.wait(t)

	assertFile(t, out, "k,25\n")
}

// A tuple must not be ACKed while its log append is outstanding.
func TestNoAckBeforeLogIsDurable(t *testing.T) {
	bin, hydfs := buildOp(t, "count"), startFakeHyDFS(t)
	addr, port := freeAddr(t)
	out := filepath.Join(t.TempDir(), "out.txt")
	args := []string{"--port=" + port, "--task-id=stage1-task-0", "--num-sources=1",
		"--hydfs-leader=" + hydfs.addr, "--output=" + out}
	p := startOp(t, bin, args...)

	s := newReliableSender([]string{addr}, nil)
	defer s.close()
	mustSend(t, s, tuple(0, "STOP"))

	hold := make(chan struct{})
	hydfs.mu.Lock()
	hydfs.hold = hold
	hydfs.mu.Unlock()

	conn, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if err := json.NewEncoder(conn).Encode(tuple(1, "STOP")); err != nil {
		t.Fatal(err)
	}
	conn.SetReadDeadline(time.Now().Add(500 * time.Millisecond))
	var netErr net.Error
	if _, err := conn.Read(make([]byte, 1)); !errors.As(err, &netErr) || !netErr.Timeout() {
		t.Fatalf("got a reply while the log append was outstanding (err=%v)", err)
	}

	// Killed before the append: the tuple was never ACKed, so upstream resends it.
	p.kill(t)
	hydfs.mu.Lock()
	hydfs.hold = nil
	hydfs.mu.Unlock()
	close(hold)
	if strings.Contains(hydfs.read("stage1-task-0.wal.0000"), `"t1"`) {
		t.Fatal("t1 reached the log, so this test no longer covers the un-ACKed case")
	}
	p = startOp(t, bin, args...)
	mustSend(t, s, tuple(1, "STOP"), eof("src-eof"))
	p.wait(t)
	assertFile(t, out, "STOP,2\n")
}

// A task that crashes after it finished must not produce its output again.
func TestRestartAfterFinishIsANoOp(t *testing.T) {
	bin, hydfs := buildOp(t, "count"), startFakeHyDFS(t)
	addr, port := freeAddr(t)
	out := filepath.Join(t.TempDir(), "out.txt")
	args := []string{"--port=" + port, "--task-id=stage1-task-0", "--num-sources=1",
		"--hydfs-leader=" + hydfs.addr, "--hydfs-dest=result.txt", "--output=" + out}

	p := startOp(t, bin, args...)
	s := newReliableSender([]string{addr}, nil)
	defer s.close()
	mustSend(t, s, tuple(0, "STOP"), eof("src-eof"))
	p.wait(t)
	startOp(t, bin, args...).wait(t)

	assertFile(t, out, "STOP,1\n")
	if got := hydfs.read("result.txt"); got != "STOP,1\n" {
		t.Errorf("HyDFS copy = %q, want one line", got)
	}
	if _, err := os.Stat(out + ".partial"); !os.IsNotExist(err) {
		t.Errorf("left a .partial file behind (stat: %v)", err)
	}
}

func TestSenderFailsInsteadOfDropping(t *testing.T) {
	addr, _ := freeAddr(t) // Nothing listens here.
	s := newReliableSender([]string{addr}, nil)
	s.budget = 200 * time.Millisecond
	if err := s.send(tuple(0, "x")); err == nil {
		t.Fatal("send to an unreachable task returned nil")
	}
}

func TestLoadFailsWhenHyDFSIsUnreachable(t *testing.T) {
	addr, _ := freeAddr(t)
	l := newHyDFSLog(addr, "stage1-task-0")
	l.budget = 200 * time.Millisecond
	if _, err := l.load(); err == nil {
		t.Fatal("load treated an unreachable log as an empty one")
	}
}

func TestLogSpansSegments(t *testing.T) {
	hydfs := startFakeHyDFS(t)
	const n = 2*segmentAppends + 5
	write := func(l *hydfsLog, from, to int) {
		t.Helper()
		for i := from; i < to; i++ {
			tup := tuple(i, "k")
			if err := l.append([]logRecord{{Tuple: &tup}}); err != nil {
				t.Fatal(err)
			}
		}
	}
	write(newHyDFSLog(hydfs.addr, "task"), 0, n)

	// A restarted task reads all segments and continues in a new one.
	restarted := newHyDFSLog(hydfs.addr, "task")
	if _, err := restarted.load(); err != nil {
		t.Fatal(err)
	}
	write(restarted, n, n+1)

	records, err := newHyDFSLog(hydfs.addr, "task").load()
	if err != nil {
		t.Fatal(err)
	}
	if len(records) != n+1 {
		t.Fatalf("loaded %d records, want %d", len(records), n+1)
	}
	for i, rec := range records {
		if want := fmt.Sprintf("t%d", i); rec.Tuple.ID != want {
			t.Fatalf("record %d has ID %s, want %s", i, rec.Tuple.ID, want)
		}
	}
	if hydfs.read("task.wal.0003") == "" {
		t.Error("the restarted task did not start a new segment")
	}
}

func TestParseLog(t *testing.T) {
	good := `{"tuple":{"type":"tuple","key":"k","value":"v","id":"t1","is_eof":false}}` + "\n"
	for _, tc := range []struct {
		name, content string
		want          int
		wantErr       bool
	}{
		{"empty", "", 0, false},
		{"two records", good + good, 2, false},
		{"cut-off last record", good + good[:20], 1, false},
		{"corrupt middle", good + "garbage\n" + good, 0, true},
	} {
		records, err := parseLog(tc.content)
		if (err != nil) != tc.wantErr || len(records) != tc.want && !tc.wantErr {
			t.Errorf("%s: got %d records, err %v", tc.name, len(records), err)
		}
	}
}

func TestOutputsOfOneTupleGetDistinctIDs(t *testing.T) {
	x := newExactlyOnceTask(opFunc(func(t Tuple, emit func(Tuple)) {
		emit(t)
		emit(t)
		emit(Tuple{IsEOF: true}) // The framework owns EOFs.
	}), exactlyOnceConfig{})
	outputs := x.process(tuple(1, "k"))
	if len(outputs) != 2 || outputs[0].ID != "t1" || outputs[1].ID != "t1#1" {
		t.Errorf("outputs = %+v, want IDs t1 and t1#1", outputs)
	}
}

type opFunc func(Tuple, func(Tuple))

func (f opFunc) Process(t Tuple, emit func(Tuple)) { f(t, emit) }

func assertFile(t *testing.T, path, want string) {
	t.Helper()
	got, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if string(got) != want {
		t.Errorf("%s = %q, want %q", filepath.Base(path), got, want)
	}
}
