//go:build linux

package worker

import (
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/Zeno-L2/zeno-executor/internal/recovery"
	"github.com/Zeno-L2/zeno-executor/internal/workerproc"
)

// isolated is a worker process under a Host that enforces everything,
// and the STF worker it started.
type isolated struct {
	proc *workerproc.Process
	fake *fakeSupervisor
	stf  int // the STF worker's process id
	exit chan workerproc.Exit
}

func procFile(t *testing.T, pid int, name string) string {
	t.Helper()
	b, err := os.ReadFile(fmt.Sprintf("/proc/%d/%s", pid, name))
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

// childOf waits for the one child of pid.
func childOf(t *testing.T, pid int) int {
	t.Helper()
	for deadline := time.Now().Add(20 * time.Second); time.Now().Before(deadline); time.Sleep(5 * time.Millisecond) {
		stats, _ := filepath.Glob("/proc/[0-9]*/stat")
		for _, name := range stats {
			b, err := os.ReadFile(name)
			if err != nil {
				continue // it has ended
			}
			text := string(b)
			var child, parent int
			var state string
			_, err1 := fmt.Sscanf(text, "%d", &child)
			_, err2 := fmt.Sscanf(text[strings.LastIndexByte(text, ')')+1:], "%s %d", &state, &parent)
			if err1 == nil && err2 == nil && parent == pid && state != "Z" {
				return child
			}
		}
	}
	t.Fatalf("process %d has no child", pid)
	return 0
}

// gone reports whether pid has ended, reaped or not.
func gone(pid int) bool {
	b, err := os.ReadFile(fmt.Sprintf("/proc/%d/stat", pid))
	return err != nil || strings.HasPrefix(string(b)[strings.LastIndexByte(string(b), ')')+1:], " Z")
}

// TestSTFWorkerIsIsolated starts the worker binary ISOLATED_WORKER names
// as the supervisor does on a host that separates users and enforces
// limits. The STF worker it starts must be under all of the same, and
// neither process may be left when the other ends. It needs root, a
// delegated cgroup v2 and both binaries where any user can run them.
func TestSTFWorkerIsIsolated(t *testing.T) {
	bin, stf := os.Getenv("ISOLATED_WORKER"), os.Getenv("STF_WORKER")
	if bin == "" || stf == "" {
		t.Skip("ISOLATED_WORKER and STF_WORKER do not name both programs")
	}
	host := workerproc.NewHost()
	if limits, uids, netns, reason := host.Enforcement(); !limits || !uids || !netns {
		t.Fatalf("this host does not enforce everything: %s", reason)
	}
	const uid = 10001
	storage, err := os.MkdirTemp("", "isolated-")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = os.RemoveAll(storage) }()
	if err := os.Chmod(storage, 0o755); err != nil {
		t.Fatal(err)
	}
	cfg := validWorkerConfig(storage)
	cfg.STFWorkerBinary = stf
	if err := host.PrepareDir(cfg.DomainDir(), uid); err != nil {
		t.Fatal(err)
	}
	layout := recovery.ResolveLayout(storage, cfg.DomainID)

	start := func(memory int64) *isolated {
		ours, theirs, err := workerproc.Socketpair()
		if err != nil {
			t.Fatal(err)
		}
		conn, err := net.FileConn(ours)
		if err != nil {
			t.Fatal(err)
		}
		_ = ours.Close()
		p, err := host.Start(workerproc.Spec{
			Path: bin, Name: "worker-1", UID: uid, Conn: theirs,
			Env:    []string{fmt.Sprintf("GOMEMLIMIT=%d", memory-memory/10)},
			Limits: workerproc.Limits{MemoryBytes: memory, CPUs: 1},
		})
		_ = theirs.Close()
		if err != nil {
			t.Fatal(err)
		}
		r := &isolated{proc: p, exit: make(chan workerproc.Exit, 1)}
		// newFake makes the directories, which here belong to the worker.
		r.fake = &fakeSupervisor{t: t, conn: conn, cfg: cfg, chain: buildChain(t, 12, dense), frontier: frontierFor, layout: layout, done: make(chan struct{})}
		r.fake.anchor = newFakeAnchor
		go r.fake.run()
		go func() { r.exit <- p.Wait() }()
		return r
	}
	ended := func(r *isolated, who string) workerproc.Exit {
		select {
		case e := <-r.exit:
			for deadline := time.Now().Add(5 * time.Second); !gone(r.stf); time.Sleep(5 * time.Millisecond) {
				if time.Now().After(deadline) {
					t.Fatalf("the STF worker is left after %s ended", who)
				}
			}
			return e
		case <-time.After(20 * time.Second):
			t.Fatalf("the worker is left after %s ended", who)
			return workerproc.Exit{}
		}
	}

	r := start(256 << 20)
	r.stf = childOf(t, r.proc.PID())
	waitForHeight(t, layout, 6, 20*time.Second)

	status := procFile(t, r.stf, "status")
	for _, line := range []string{
		fmt.Sprintf("Uid:\t%d\t%d\t%d\t%d\n", uid, uid, uid, uid),
		fmt.Sprintf("Gid:\t%d\t%d\t%d\t%d\n", uid, uid, uid, uid),
		"CapEff:\t0000000000000000\n",
	} {
		if !strings.Contains(status, line) {
			t.Errorf("the STF worker's status lacks %q:\n%s", line, status)
		}
	}
	if groups := strings.Fields(status[strings.Index(status, "Groups:")+7:])[0]; groups != "NStgid:" {
		t.Errorf("the STF worker is in the group %s", groups)
	}
	if ours, its := procFile(t, r.proc.PID(), "cgroup"), procFile(t, r.stf, "cgroup"); ours != its || !strings.HasSuffix(strings.TrimSpace(its), "/worker-1") {
		t.Errorf("cgroups %q and %q", ours, its)
	}
	link := func(pid any) string {
		s, err := os.Readlink(fmt.Sprintf("/proc/%v/ns/net", pid))
		if err != nil {
			t.Fatal(err)
		}
		return s
	}
	if its := link(r.stf); its != link(r.proc.PID()) || its == link("self") {
		t.Errorf("the STF worker's network namespace %s is not the worker's own", its)
	}
	fds, err := os.ReadDir(fmt.Sprintf("/proc/%d/fd", r.stf))
	if err != nil {
		t.Fatal(err)
	}
	// It may hold its channel twice, but not the domain worker's to the
	// supervisor, which both know as descriptor 3.
	target := func(pid int, fd string) string {
		to, err := os.Readlink(fmt.Sprintf("/proc/%d/fd/%s", pid, fd))
		if err != nil {
			t.Fatal(err)
		}
		return to
	}
	channel := target(r.stf, "3")
	if channel == target(r.proc.PID(), "3") {
		t.Error("the STF worker holds the supervisor's channel")
	}
	for _, fd := range fds {
		n, err := strconv.Atoi(fd.Name())
		if to := target(r.stf, fd.Name()); err != nil || n > 3 && to != channel && to != filepath.Join(layout.State, "state.log") {
			t.Errorf("the STF worker holds descriptor %s: %s", fd.Name(), to)
		}
	}
	info, err := os.Stat(filepath.Join(layout.State, "state.log"))
	if err != nil {
		t.Fatal(err)
	}
	if owner := info.Sys().(*syscall.Stat_t).Uid; owner != uid {
		t.Errorf("the state belongs to uid %d", owner)
	}

	// The supervisor kills the worker it knows.
	if err := r.proc.Signal(syscall.SIGKILL); err != nil {
		t.Fatal(err)
	}
	if e := ended(r, "the worker"); e.Signal != syscall.SIGKILL {
		t.Errorf("the worker's end is %+v", e)
	}

	// The STF worker dies, and the worker with it, as a failure that counts.
	r = start(256 << 20)
	r.stf = childOf(t, r.proc.PID())
	waitForHeight(t, layout, 10, 20*time.Second)
	if err := syscall.Kill(r.stf, syscall.SIGKILL); err != nil {
		t.Fatal(err)
	}
	if e := ended(r, "the STF worker"); e.Code != 1 {
		t.Errorf("the worker's end is %+v, want exit status 1", e)
	}

	// The two share one memory limit, and running into it ends both.
	r = start(256 << 20)
	r.stf = childOf(t, r.proc.PID())
	leaf := filepath.Join("/sys/fs/cgroup", strings.TrimPrefix(strings.TrimSpace(procFile(t, r.stf, "cgroup")), "0::"))
	if err := os.WriteFile(filepath.Join(leaf, "memory.max"), []byte("65536"), 0); err != nil {
		t.Fatal(err)
	}
	if e := ended(r, "running out of memory"); !e.OOMKilled {
		t.Errorf("the worker's end is %+v, want it killed for its memory", e)
	}
}
