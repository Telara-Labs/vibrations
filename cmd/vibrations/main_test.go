package main

import (
	"bufio"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"sync"
	"testing"
)

type agent struct {
	t     *testing.T
	cmd   *exec.Cmd
	in    io.WriteCloser
	lines *bufio.Scanner
	next  int
}

func build(t *testing.T) string {
	t.Helper()
	if testing.Short() {
		t.Skip("starts real processes")
	}
	binary := filepath.Join(t.TempDir(), "vibrations")
	if out, err := exec.Command("go", "build", "-o", binary, ".").CombinedOutput(); err != nil {
		t.Fatalf("%v\n%s", err, out)
	}
	return binary
}

func start(t *testing.T, binary, dir, session string) *agent {
	t.Helper()
	cmd := exec.Command(binary, "-dir", dir, "-session", session)
	in, err := cmd.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	out, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	cmd.Stderr = os.Stderr
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { in.Close(); cmd.Process.Kill(); cmd.Wait() })
	lines := bufio.NewScanner(out)
	lines.Buffer(nil, 8<<20)
	return &agent{t: t, cmd: cmd, in: in, lines: lines}
}

func (a *agent) call(tool string, args map[string]any) (string, error) {
	a.next++
	line, err := json.Marshal(map[string]any{"jsonrpc": "2.0", "id": a.next, "method": "tools/call", "params": map[string]any{"name": tool, "arguments": args}})
	if err != nil {
		return "", err
	}
	if _, err := a.in.Write(append(line, '\n')); err != nil {
		return "", err
	}
	if !a.lines.Scan() {
		return "", fmt.Errorf("the process ended: %v", a.lines.Err())
	}
	var r struct {
		ID     int `json:"id"`
		Result struct {
			IsError bool                    `json:"isError"`
			Content []struct{ Text string } `json:"content"`
		} `json:"result"`
	}
	if err := json.Unmarshal(a.lines.Bytes(), &r); err != nil || r.ID != a.next || len(r.Result.Content) != 1 {
		return "", fmt.Errorf("answer to call %d = %s, %v", a.next, a.lines.Bytes(), err)
	}
	if r.Result.IsError {
		return "", fmt.Errorf("%s", r.Result.Content[0].Text)
	}
	return r.Result.Content[0].Text, nil
}

func (a *agent) must(tool string, args map[string]any) string {
	text, err := a.call(tool, args)
	if err != nil {
		a.t.Errorf("%s: %v", tool, err)
	}
	return text
}

var channelID = regexp.MustCompile(`[0-9a-f]{8}-[0-9a-f-]{27}`)

func everyBody(a *agent, channel string) []string {
	var bodies []string
	for after := int64(0); ; {
		var res struct {
			Data struct {
				Messages []struct{ Body string } `json:"messages"`
				Next     int64                   `json:"next_after"`
			} `json:"data"`
		}
		if err := json.Unmarshal([]byte(a.must("read_message", map[string]any{"channel_id": channel, "all": true, "after": after})), &res); err != nil {
			a.t.Error(err)
			return nil
		}
		for _, m := range res.Data.Messages {
			bodies = append(bodies, m.Body)
		}
		if after = res.Data.Next; after == 0 {
			return bodies
		}
	}
}

func TestProcessesStartedTogetherShareEveryMessage(t *testing.T) {
	binary := build(t)
	for round := range 4 {
		dir := filepath.Join(t.TempDir(), "fresh")
		const processes, each = 6, 20
		var wg sync.WaitGroup
		channels, read := make([]string, processes), make([][]string, processes)
		written, begin := sync.WaitGroup{}, make(chan struct{})
		written.Add(processes)
		for i := range processes {
			a := start(t, binary, dir, fmt.Sprintf("p%d", i))
			wg.Go(func() {
				<-begin
				channels[i] = channelID.FindString(a.must("open_channel", map[string]any{"kind": "task", "resource": "ABC-1"}))
				for n := range each {
					a.must("write_message", map[string]any{"channel_id": channels[i], "kind": "note", "body": fmt.Sprintf("p%d-%d", i, n)})
				}
				written.Done()
				written.Wait()
				read[i] = everyBody(a, channels[i])
			})
		}
		close(begin)
		wg.Wait()
		if t.Failed() {
			t.Fatalf("round %d failed", round)
		}
		for i := range processes {
			if channels[i] == "" || channels[i] != channels[0] {
				t.Fatalf("round %d: channels = %v", round, channels)
			}
			if len(read[i]) != processes*each || !slices.Equal(read[i], read[0]) {
				t.Fatalf("round %d: process %d read %d of %d messages, or in another order", round, i, len(read[i]), processes*each)
			}
		}
		for i := range processes {
			last := -1
			for _, body := range read[0] {
				var from, n int
				fmt.Sscanf(body, "p%d-%d", &from, &n)
				if from == i {
					if n != last+1 {
						t.Fatalf("round %d: message %d of process %d follows %d", round, n, i, last)
					}
					last = n
				}
			}
		}
	}
}

func TestAKilledProcessLosesNoAcceptedMessage(t *testing.T) {
	binary, dir := build(t), t.TempDir()
	reader := start(t, binary, dir, "reader")
	channel := channelID.FindString(reader.must("open_channel", map[string]any{"kind": "task", "resource": "ABC-1"}))
	var accepted []string
	for round := range 5 {
		writer := start(t, binary, dir, fmt.Sprintf("w%d", round))
		writer.must("join_channel", map[string]any{"channel_id": channel})
		count := make(chan int, 1000)
		go func() {
			defer close(count)
			for n := range 60 {
				if _, err := writer.call("write_message", map[string]any{"channel_id": channel, "kind": "note", "body": fmt.Sprintf("r%d-%d", round, n)}); err != nil {
					return
				}
				count <- n
			}
		}()
		for n := range count {
			accepted = append(accepted, fmt.Sprintf("r%d-%d", round, n))
			if n == 10+round*3 {
				writer.cmd.Process.Kill()
			}
		}
	}
	got := everyBody(reader, channel)
	for _, body := range accepted {
		if !slices.Contains(got, body) {
			t.Errorf("accepted message %s is gone", body)
		}
	}
	seen := map[string]bool{}
	for _, body := range got {
		if seen[body] || !strings.HasPrefix(body, "r") {
			t.Errorf("message %q is repeated or damaged", body)
		}
		seen[body] = true
	}
	if len(got) > len(accepted)+5 {
		t.Errorf("%d messages stored, %d accepted", len(got), len(accepted))
	}
}

func TestCommandRefusesAReachItDoesNotKnow(t *testing.T) {
	out, err := exec.Command(build(t), "-dir", t.TempDir(), "-reach", "everyone").CombinedOutput()
	if err == nil || !strings.Contains(string(out), "reach") {
		t.Errorf("unknown reach = %v, %s", err, out)
	}
}

func TestMessagesSentBeforeACloseReachASessionThatStartsLater(t *testing.T) {
	binary, dir := build(t), t.TempDir()
	reader, writer := start(t, binary, dir, "reader"), start(t, binary, dir, "writer")
	id := regexp.MustCompile(`[0-9a-f-]{36}`).FindString(reader.must("open_channel", map[string]any{"kind": "task", "resource": "AB-1"}))
	writer.must("join_channel", map[string]any{"channel_id": id})
	writer.must("write_message", map[string]any{"channel_id": id, "kind": "decision", "body": "do not rename the table"})
	writer.must("close_channel", map[string]any{"channel_id": id})
	reader.in.Close()
	reader.cmd.Wait()
	again := start(t, binary, dir, "reader")
	if out := again.must("list_channels", map[string]any{}); !strings.Contains(out, id) || !strings.Contains(out, `"unread"`) {
		t.Errorf("the notice is lost when the channel closes: %s", out)
	}
	if out := again.must("read_message", map[string]any{"channel_id": id}); !strings.Contains(out, "do not rename the table") {
		t.Errorf("the message is lost when the channel closes: %s", out)
	}
	if out := again.must("list_channels", map[string]any{}); strings.Contains(out, id) {
		t.Errorf("a message that was read is still unread: %s", out)
	}
}
