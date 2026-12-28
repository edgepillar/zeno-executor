package worker

import (
	"context"
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/zenon-network/go-zenon/common/types"

	"github.com/Zeno-L2/zeno-executor/domain"
	"github.com/Zeno-L2/zeno-executor/internal/ipc"
	"github.com/Zeno-L2/zeno-executor/internal/recovery"
)

// TestRunOnAnSTFWorker runs the worker process's entry point with the
// STF worker STF_WORKER names, over the supervisor's channel.
func TestRunOnAnSTFWorker(t *testing.T) {
	binary := os.Getenv("STF_WORKER")
	if binary == "" {
		t.Skip("STF_WORKER names no STF worker")
	}
	noPlugin := func(ipc.WorkerConfig) (domain.Domain, error) {
		t.Error("the Go domain was built")
		return payloadDomain{}, nil
	}
	start := func(cfg ipc.WorkerConfig) (fake *fakeSupervisor, stop, exit func() int) {
		a, b := net.Pipe()
		fake = newFake(t, b, cfg, buildChain(t, 12, dense), frontierFor)
		go fake.run()
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan int, 1)
		go func() { done <- run(ctx, a, noPlugin) }()
		exit = func() int {
			defer cancel()
			var status int
			select {
			case status = <-done:
			case <-time.After(30 * time.Second):
				t.Fatal("the worker does not end")
			}
			a.Close()
			<-fake.done
			return status
		}
		return fake, func() int { cancel(); return exit() }, exit
	}

	cfg := validWorkerConfig(t.TempDir())
	cfg.STFWorkerBinary = binary
	fake, stop, _ := start(cfg)
	waitForHeight(t, fake.layout, 4, 20*time.Second)
	if status := stop(); status != 0 {
		t.Fatalf("status = %d, want 0", status)
	}
	if len(fake.committed) == 0 {
		t.Fatal("no batch was reported")
	}
	for _, name := range []string{filepath.Join(fake.layout.State, "state.log"), fake.layout.STF} {
		if _, err := os.Stat(name); err != nil {
			t.Fatalf("%s: %v", filepath.Base(name), err)
		}
	}
	if snaps, err := os.ReadDir(fake.layout.Snapshots); err != nil || len(snaps) != 0 {
		t.Fatalf("%d snapshots, %v, want none", len(snaps), err)
	}
	fake, stop, _ = start(cfg) // again, over what is on disk
	waitForHeight(t, fake.layout, 6, 20*time.Second)
	if status := stop(); status != 0 {
		t.Fatalf("status after a restart = %d, want 0", status)
	}
	cfg.STFSpecHash[0] ^= 1
	if _, _, exit := start(cfg); exit() != ipc.ExitHalted {
		t.Error("the state of another stfSpecHash does not halt the worker")
	}

	refused := func(name string, want int, change func(*ipc.WorkerConfig)) {
		cfg := validWorkerConfig(t.TempDir())
		cfg.STFWorkerBinary = binary
		change(&cfg)
		a, b := net.Pipe()
		defer a.Close()
		fake := newFake(t, b, cfg, nil, fixedFrontier(0))
		go fake.run()
		if status := run(context.Background(), a, noPlugin); status != want {
			t.Errorf("%s: status = %d, want %d", name, status, want)
		}
	}
	refused("another genesis", ipc.ExitConfig, func(c *ipc.WorkerConfig) { c.GenesisStateRoot = types.Hash{1} })
	refused("mainnet", ipc.ExitConfig, func(c *ipc.WorkerConfig) { c.NetworkName = "mainnet" })
	refused("damaged state", ipc.ExitConfig, func(c *ipc.WorkerConfig) {
		l, err := recovery.NewLayout(c.StoragePath, c.DomainID)
		if err == nil {
			err = os.MkdirAll(l.State, 0o700)
		}
		if err == nil {
			err = os.WriteFile(filepath.Join(l.State, "state.log"), make([]byte, 200), 0o600)
		}
		if err != nil {
			t.Fatal(err)
		}
	})
	refused("no such program", ipc.ExitConfig, func(c *ipc.WorkerConfig) { c.STFWorkerBinary = "/no/such/program" })
}
