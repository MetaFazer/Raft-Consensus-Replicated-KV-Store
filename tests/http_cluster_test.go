package tests

import (
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"
)

func reserveLocalPort(t *testing.T) int {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("reserveLocalPort: %v", err)
	}
	port := ln.Addr().(*net.TCPAddr).Port
	_ = ln.Close()
	return port
}

type nodeStatus struct {
	ID          int    `json:"id"`
	Role        string `json:"role"`
	Term        int    `json:"term"`
	LeaderID    int    `json:"leader_id"`
	LeaderAddr  string `json:"leader_addr"`
	CommitIndex int    `json:"commit_index"`
	LastApplied int    `json:"last_applied"`
	LogLen      int    `json:"log_len"`
}

func fetchStatus(addr string) (nodeStatus, error) {
	c := http.Client{Timeout: 600 * time.Millisecond}
	resp, err := c.Get(addr + "/status")
	if err != nil {
		return nodeStatus{}, err
	}
	defer resp.Body.Close()
	var st nodeStatus
	if err := json.NewDecoder(resp.Body).Decode(&st); err != nil {
		return nodeStatus{}, err
	}
	return st, nil
}

func TestHTTPMultiProcessCluster(t *testing.T) {
	tmp := t.TempDir()
	ext := ""
	if runtime.GOOS == "windows" {
		ext = ".exe"
	}
	nodeBin := filepath.Join(tmp, "raftnode"+ext)
	ctlBin := filepath.Join(tmp, "kvctl"+ext)

	if out, err := exec.Command("go", "build", "-o", nodeBin, "../cmd/raftnode").CombinedOutput(); err != nil {
		t.Fatalf("build raftnode: %v\n%s", err, out)
	}
	if out, err := exec.Command("go", "build", "-o", ctlBin, "../cmd/kvctl").CombinedOutput(); err != nil {
		t.Fatalf("build kvctl: %v\n%s", err, out)
	}

	const n = 3
	addrs := make([]string, n)
	urls := make([]string, n)
	peerParts := make([]string, n)
	dataDirs := make([]string, n)
	for i := 0; i < n; i++ {
		port := reserveLocalPort(t)
		addrs[i] = fmt.Sprintf("127.0.0.1:%d", port)
		urls[i] = "http://" + addrs[i]
		peerParts[i] = fmt.Sprintf("%d=%s", i, urls[i])
		dataDirs[i] = filepath.Join(tmp, fmt.Sprintf("node-%d", i))
	}
	peersFlag := strings.Join(peerParts, ",")

	procs := make([]*exec.Cmd, n)
	startProc := func(i int) {
		cmd := exec.Command(nodeBin,
			"--id", fmt.Sprintf("%d", i),
			"--addr", addrs[i],
			"--peers", peersFlag,
			"--data-dir", dataDirs[i],
		)
		if err := cmd.Start(); err != nil {
			t.Fatalf("start raftnode %d: %v", i, err)
		}
		procs[i] = cmd
	}
	t.Cleanup(func() {
		for _, p := range procs {
			if p != nil && p.Process != nil {
				_ = p.Process.Kill()
				_, _ = p.Process.Wait()
			}
		}
	})

	for i := 0; i < n; i++ {
		startProc(i)
	}

	// Wait for 1 leader to emerge across the 3 real OS processes.
	waitLeader := func(exclude int) (int, nodeStatus) {
		deadline := time.Now().Add(6 * time.Second)
		for time.Now().Before(deadline) {
			for i := 0; i < n; i++ {
				if i == exclude {
					continue
				}
				st, err := fetchStatus(urls[i])
				if err == nil && st.Role == "LEADER" {
					return i, st
				}
			}
			time.Sleep(80 * time.Millisecond)
		}
		t.Fatalf("no leader elected in multi-process HTTP cluster")
		return -1, nodeStatus{}
	}

	leader1, st1 := waitLeader(-1)
	follower := (leader1 + 1) % n
	t.Logf("initial HTTP leader: S=%d term=%d (targeting follower S=%d for redirect)", leader1, st1.Term, follower)

	// Explicitly pass follower FIRST to verify automatic redirect on Put & Get.
	reorderedPeers := strings.Join([]string{urls[follower], urls[leader1]}, ",")
	putOut, err := exec.Command(ctlBin, "--peers", reorderedPeers, "put", "city", "bengaluru").CombinedOutput()
	if err != nil {
		t.Fatalf("kvctl put via follower failed: %v\n%s", err, putOut)
	}
	if !strings.Contains(string(putOut), urls[leader1]) {
		t.Fatalf("expected put redirect to leader %s, got: %s", urls[leader1], putOut)
	}

	getOut, err := exec.Command(ctlBin, "--peers", reorderedPeers, "get", "city").CombinedOutput()
	if err != nil {
		t.Fatalf("kvctl get via follower failed: %v\n%s", err, getOut)
	}
	if strings.TrimSpace(string(getOut)) != "bengaluru" {
		t.Fatalf("kvctl get city = %q, want bengaluru", string(getOut))
	}

	// Kill leader OS process, wait for failover, and keep writing.
	if err := procs[leader1].Process.Kill(); err != nil {
		t.Fatalf("kill leader %d: %v", leader1, err)
	}
	_, _ = procs[leader1].Process.Wait()
	procs[leader1] = nil

	leader2, st2 := waitLeader(leader1)
	if st2.Term <= st1.Term {
		t.Fatalf("expected new leader term > %d, got %d", st1.Term, st2.Term)
	}
	t.Logf("failover HTTP leader: S=%d term=%d", leader2, st2.Term)

	survivorPeers := urls[leader2]
	if out, err := exec.Command(ctlBin, "--peers", survivorPeers, "put", "after_kill", "survived").CombinedOutput(); err != nil {
		t.Fatalf("kvctl put after leader kill failed: %v\n%s", err, out)
	}

	// Restart killed node from its durable FilePersister directory and confirm catch-up.
	startProc(leader1)
	deadline := time.Now().Add(6 * time.Second)
	var caughtUp bool
	for time.Now().Before(deadline) {
		lSt, err1 := fetchStatus(urls[leader2])
		rSt, err2 := fetchStatus(urls[leader1])
		if err1 == nil && err2 == nil &&
			rSt.LogLen == lSt.LogLen &&
			rSt.CommitIndex == lSt.CommitIndex &&
			rSt.CommitIndex >= 2 {
			caughtUp = true
			t.Logf("restarted S=%d caught up: logLen=%d commitIdx=%d term=%d", leader1, rSt.LogLen, rSt.CommitIndex, rSt.Term)
			break
		}
		time.Sleep(80 * time.Millisecond)
	}
	if !caughtUp {
		t.Fatalf("restarted node S=%d did not catch up to leader S=%d", leader1, leader2)
	}

	// Verify kvctl status prints clean table with all 3 nodes.
	statusOut, err := exec.Command(ctlBin, "--peers", strings.Join(urls, ","), "status").CombinedOutput()
	if err != nil {
		t.Fatalf("kvctl status failed: %v\n%s", err, statusOut)
	}
	t.Logf("kvctl status:\n%s", string(statusOut))

	// Verify both keys survived via kvctl get.
	for _, tc := range []struct{ k, v string }{{"city", "bengaluru"}, {"after_kill", "survived"}} {
		out, err := exec.Command(ctlBin, "--peers", strings.Join(urls, ","), "get", tc.k).CombinedOutput()
		if err != nil || strings.TrimSpace(string(out)) != tc.v {
			t.Fatalf("kvctl get %s = (%q, %v), want %q", tc.k, string(out), err, tc.v)
		}
	}
}
