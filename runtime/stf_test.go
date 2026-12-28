package runtime

import (
	"encoding/json"
	"errors"
	"os"
	"testing"

	"github.com/zenon-network/go-zenon/chain/nom"
	"github.com/zenon-network/go-zenon/common/types"

	"github.com/Zeno-L2/zeno-executor/internal/recovery"
)

// anchorOf is the position stf.json says the STF worker's durable root
// is at.
func anchorOf(t *testing.T, cfg Config) recovery.Position {
	t.Helper()
	var j struct{ Anchor recovery.Position }
	b, err := os.ReadFile(layoutOf(t, cfg).STF)
	if err == nil {
		err = json.Unmarshal(b, &j)
	}
	if err != nil {
		t.Fatalf("stf.json: %v", err)
	}
	return j.Anchor
}

// TestSecondReorgBelowTheDurableRoot takes back the acceptance the STF
// worker's durable root rests on, with a second reorg that comes before
// the executor is where it was before the first. The domain has inputs at
// heights 1 and 13 only.
//
// The executor has its batch 0 (height 1) accepted, sees that at height
// 11, commits batch 1 at height 13 and moves the durable root to batch 0.
// The first reorg goes back to height 11. Nothing is committed between
// heights 1 and 13, so the rollback ends at height 1. The second goes back
// to height 5, and another member's batch over both heights is accepted
// in the place of batch 0. The STF worker cannot take batch 0 back, so
// the domain halts, and it follows the new chain once it has synced anew.
func TestSecondReorgBelowTheDurableRoot(t *testing.T) {
	if !onSTF() {
		t.Skip("STF_WORKER names no STF worker")
	}
	chain := func(salt func(uint64) byte) []*nom.DetailedMomentum {
		return buildShape(1, 30, salt, func(h uint64) int {
			if h == 1 || h == 13 {
				return 2
			}
			return 0
		})
	}
	first := chain(zeroSalt)
	second := chain(saltFrom(12, 1))
	third := chain(saltFrom(6, 2))
	foreign := naturalRun(t, third, 13)
	if len(foreign) != 1 {
		t.Fatalf("natural run made %d batches, want 1", len(foreign))
	}

	src := &chainSource{}
	cfg := validConfig(t, src)
	cur := &fakeCursor{}
	cfg.Cursor = cur
	l := startRun(t, cfg, src, scriptDomain{})
	l.step(first, 1+cfg.ConfirmationDepth)
	own, _ := recordAt(t, cfg, 0)
	entries := othersOf(foreign)[:0]
	for _, e := range entriesOf(append(foreign[:0:0], own)) {
		e.ExecutorPillar = cfg.PillarName
		entries = append(entries, e)
	}
	cur.accept(1, entries)
	cur.mu.Lock()
	cur.at = []uint64{11}
	cur.mu.Unlock()
	src.set(first, 11+cfg.ConfirmationDepth)
	for range 3 {
		l.settle()
	}
	if a := anchorOf(t, cfg); a.MomentumHeight != 0 {
		t.Fatalf("the durable root moved to height %d with the cursor at height 1", a.MomentumHeight)
	}
	l.step(first, 13+cfg.ConfirmationDepth)
	l.waitFor("the durable root at batch 0", func() bool { return anchorOf(t, cfg).NextBatchID == 1 })
	if err := l.stop(); err != nil {
		t.Fatalf("Run: %v", err)
	}

	src.set(second, 13)
	cfg.RollbackReorg = []types.Hash{momHash(13, 0)}
	l = startRun(t, cfg, src, scriptDomain{})
	l.waitFor("the rollback", l.cursorHeight(1))
	if err := l.stop(); err != nil {
		t.Fatalf("Run after the first reorg: %v", err)
	}

	cur.accept(1, othersOf(foreign))
	src.set(third, 14+cfg.ConfirmationDepth)
	l = startRun(t, cfg, src, scriptDomain{})
	root := layoutOf(t, cfg).Root
	haltNames(t, l.exit(), "batch 0", "durable root", "took back", "remove "+root+" and re-sync")
	requireRecordInputs(t, cfg, 0, own)

	if err := os.RemoveAll(root); err != nil {
		t.Fatal(err)
	}
	l = startRun(t, cfg, src, scriptDomain{})
	waitNextBatchID(t, cfg, 1)
	if err := l.stop(); err != nil {
		t.Fatalf("Run after the re-sync: %v", err)
	}
	requireExactRecord(t, cfg, 0, foreign[0])
}

// TestDurableRootFollowsASync starts a new executor on a chain whose
// batches were accepted long ago, each one momentum after its last input.
// Its STF worker's durable root moves along with the sync, also when the
// domain has nothing new after it, and a read that fails only delays it.
func TestDurableRootFollowsASync(t *testing.T) {
	if !onSTF() {
		t.Skip("STF_WORKER names no STF worker")
	}
	nat := naturalPerMomentum(t)
	lowerCommitInterval(t, 1) // a commit per batch
	src := &chainSource{}
	src.set(variedChain(15), 14)
	cfg, cur, _ := resyncConfig(t, src, nat, 0)
	for id := range nat {
		cur.at = append(cur.at, uint64(id)+2)
	}
	cur.atErr = errors.New("the node is away")
	l := startRun(t, cfg, src, scriptDomain{})
	waitNextBatchID(t, cfg, 12)
	if a := anchorOf(t, cfg); a.MomentumHeight != 0 {
		t.Fatalf("the durable root moved to height %d without an answer", a.MomentumHeight)
	}
	cur.mu.Lock()
	cur.atErr = nil
	cur.mu.Unlock()
	// The last consumed momentum is 12, so what is accepted at 10 counts:
	// the batches of the momenta up to 9.
	l.waitFor("the durable root at batch 8", func() bool { return anchorOf(t, cfg).NextBatchID == 9 })
	if err := l.stop(); err != nil {
		t.Fatalf("Run: %v", err)
	}

	// The next start applies the three batches after it and asks at the
	// momentum of a committed position.
	l = startRun(t, cfg, src, scriptDomain{})
	src.set(variedChain(15), 15)
	l.waitFor("the durable root at batch 9", func() bool { return anchorOf(t, cfg).NextBatchID == 10 })
	if err := l.stop(); err != nil {
		t.Fatalf("Run after a restart: %v", err)
	}
}
