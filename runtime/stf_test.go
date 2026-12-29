package runtime

import (
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"github.com/zenon-network/go-zenon/chain/nom"
	"github.com/zenon-network/go-zenon/common/types"

	"github.com/Zeno-L2/zeno-executor/internal/batch"
	"github.com/Zeno-L2/zeno-executor/internal/codec"
	"github.com/Zeno-L2/zeno-executor/internal/ledger"
	"github.com/Zeno-L2/zeno-executor/internal/recovery"
	"github.com/Zeno-L2/zeno-executor/internal/workerproc"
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
	// The cursor is at momentum 12, so what is accepted at 10 counts:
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

// TestAFalseAnswerHalts has the STF worker say a wrong root, at the first
// input and when a start applies the committed batches again. The domain
// halts, since another try would end the same way, and commits nothing.
func TestAFalseAnswerHalts(t *testing.T) {
	if !onSTF() {
		t.Skip("STF_WORKER names no STF worker")
	}
	liar := liarAbout(t, "input")
	for _, honest := range []uint64{0, 2} { // batches before the liar starts
		t.Run(fmt.Sprintf("after %d batches", honest), func(t *testing.T) {
			lowerCommitInterval(t, 1)
			src := &chainSource{}
			cfg := validConfig(t, src)
			if honest > 0 {
				src.set(variedChain(15), 1)
				l := startRun(t, cfg, src, scriptDomain{})
				for id := range honest {
					src.set(variedChain(15), id+1+cfg.ConfirmationDepth)
					waitNextBatchID(t, cfg, id+1)
				}
				if err := l.stop(); err != nil {
					t.Fatalf("Run: %v", err)
				}
			}
			before, _ := cursorAt(t, cfg)
			src.set(variedChain(15), 14)
			cfg.StartSTF = starterOf(liar, cfg.DomainID)
			l := startRun(t, cfg, src, scriptDomain{})
			haltNames(t, l.exit(), "input 0", "the STF worker's root")
			if after, _ := cursorAt(t, cfg); after != before {
				t.Fatalf("the cursor went from %+v to %+v", before, after)
			}
		})
	}
}

// TestAFalseAcceptHalts has the STF worker name another root than the one
// it was to make durable. It did as it was told, so the next start, with one
// that says so, finds it there and goes on.
func TestAFalseAcceptHalts(t *testing.T) {
	if !onSTF() {
		t.Skip("STF_WORKER names no STF worker")
	}
	nat := naturalPerMomentum(t)
	lowerCommitInterval(t, 1)
	src := &chainSource{}
	src.set(variedChain(15), 14)
	cfg, _, _ := resyncConfig(t, src, nat, 0)
	honest := cfg.StartSTF
	cfg.StartSTF = starterOf(liarAbout(t, "accept"), cfg.DomainID)
	l := startRun(t, cfg, src, scriptDomain{})
	haltNames(t, l.exit(), "accepted in the place of")
	at := anchorOf(t, cfg)
	if at.MomentumHeight == 0 {
		t.Fatal("stf.json does not say where the durable root was to go")
	}

	cfg.StartSTF = func(dir string) (*batch.STF, error) {
		s, err := honest(dir)
		if err == nil && s.Anchor() != at.PostStateRoot {
			t.Errorf("the durable root is %s, want %s", s.Anchor(), at.PostStateRoot)
		}
		return s, err
	}
	l = startRun(t, cfg, src, scriptDomain{})
	waitNextBatchID(t, cfg, 12)
	l.waitFor("the durable root at batch 9", func() bool { return anchorOf(t, cfg).NextBatchID == 10 })
	if err := l.stop(); err != nil {
		t.Fatalf("Run after the restart: %v", err)
	}
}

// TestSecondReorgBelowTheCursor takes back the cursor's own momentum with a
// second reorg, before the executor is where it was before the first. The
// domain has inputs at heights 1, 5 and 13 only, so the first one, back to
// height 11, leaves the cursor at height 5, where the durable root of an STF
// worker is. The executor has no record of an older momentum, so it halts,
// with either STF, and syncs anew once its directory is gone.
func TestSecondReorgBelowTheCursor(t *testing.T) {
	chain := func(salt func(uint64) byte) []*nom.DetailedMomentum {
		return buildShape(1, 30, salt, func(h uint64) int {
			if h == 1 || h == 5 || h == 13 {
				return 2
			}
			return 0
		})
	}
	first := chain(zeroSalt)
	src := &chainSource{}
	cfg := validConfig(t, src)
	cur := &fakeCursor{}
	cfg.Cursor = cur

	l := startRun(t, cfg, src, scriptDomain{})
	l.step(first, 1+cfg.ConfirmationDepth)
	waitNextBatchID(t, cfg, 1)
	l.step(first, 5+cfg.ConfirmationDepth)
	waitNextBatchID(t, cfg, 2)
	batch0, _ := recordAt(t, cfg, 0)
	batch1, _ := recordAt(t, cfg, 1)
	entries := entriesOf([]codec.BatchCommitment{batch0, batch1})
	for _, e := range entries {
		e.ExecutorPillar = cfg.PillarName
	}
	cur.accept(2, entries)
	cur.mu.Lock()
	cur.at = []uint64{3, 7}
	cur.mu.Unlock()
	l.step(first, 13+cfg.ConfirmationDepth)
	l.waitFor("the last input", l.cursorHeight(13))
	if onSTF() {
		l.waitFor("the durable root at batch 1", func() bool { return anchorOf(t, cfg).MomentumHeight == 5 })
	}
	if err := l.stop(); err != nil {
		t.Fatalf("Run: %v", err)
	}

	src.set(chain(saltFrom(12, 1)), 13)
	cfg.RollbackReorg = []types.Hash{momHash(13, 0)}
	l = startRun(t, cfg, src, scriptDomain{})
	l.waitFor("the rollback", l.cursorHeight(5))
	if err := l.stop(); err != nil {
		t.Fatalf("Run after the first reorg: %v", err)
	}

	cur.accept(1, entries[:1])
	src.set(chain(saltFrom(4, 2)), 13+cfg.ConfirmationDepth)
	cfg.RollbackReorg = []types.Hash{momHash(5, 0)}
	l = startRun(t, cfg, src, scriptDomain{})
	root := layoutOf(t, cfg).Root
	haltNames(t, l.exit(), "the fork is below every momentum height", "remove "+root+" and re-sync")

	if err := os.RemoveAll(root); err != nil {
		t.Fatal(err)
	}
	l = startRun(t, cfg, src, scriptDomain{})
	l.waitFor("the new chain's last input", l.cursorHeight(13))
	if err := l.stop(); err != nil {
		t.Fatalf("Run after the re-sync: %v", err)
	}
	requireExactRecord(t, cfg, 0, batch0)
}

// failingCaps fails as often as it is told and counts its calls.
type failingCaps struct {
	fails int
	err   error
	calls int
}

func (f *failingCaps) ProveCaps(uint32, uint64, types.Hash, []codec.AssetID) (ledger.CapRead, error) {
	if f.calls++; f.calls <= f.fails {
		return ledger.CapRead{}, f.err
	}
	return ledger.CapRead{Caps: make([]ledger.CapProof, 1)}, nil
}

func TestRetryCaps(t *testing.T) {
	away, halted := errors.New("away"), fmt.Errorf("%w: x", recovery.ErrHalted)
	for _, tc := range []struct {
		fails int
		err   error
		calls int
		want  error
	}{{0, away, 1, nil}, {1, away, 2, nil}, {2, away, 3, nil}, {3, away, 3, away}, {9, away, 3, away}, {9, halted, 1, halted}} {
		src := &failingCaps{fails: tc.fails, err: tc.err}
		read, err := RetryCaps(src, recovery.RetryPolicy{SourceAttempts: 3, SourceInterval: time.Microsecond}).ProveCaps(1, 9, types.Hash{}, nil)
		if !errors.Is(err, tc.want) || (err == nil) != (len(read.Caps) == 1) || src.calls != tc.calls {
			t.Errorf("%d failures with %v: %v after %d calls, want %v after %d", tc.fails, tc.err, err, src.calls, tc.want, tc.calls)
		}
	}
}

// TestCapsComeFromOneSide requires a source of caps for the Go STF only: an
// STF worker brings its own.
func TestCapsComeFromOneSide(t *testing.T) {
	cfg := validConfig(t, &chainSource{})
	start := func(string) (*batch.STF, error) { return nil, errors.New("not here") }
	for _, tc := range []struct {
		name  string
		caps  bool
		start bool
		want  bool
	}{{"both", true, true, true}, {"the Go STF", true, false, true}, {"an STF worker", false, true, true}, {"neither", false, false, false}} {
		c := cfg
		c.StartSTF = nil
		if tc.start {
			c.StartSTF = start
		}
		if !tc.caps {
			c.Caps = nil
		}
		if err := c.validate(); (err == nil) != tc.want || err != nil && !errors.Is(err, ErrConfig) {
			t.Errorf("%s: validate = %v", tc.name, err)
		}
	}
}

// liarAbout is a program that passes everything between a domain worker and
// the STF worker of STF_WORKER, but for what: the root after an "input", or
// the root it says to "accept".
func liarAbout(t *testing.T, what string) string {
	t.Helper()
	self, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	liar := filepath.Join(t.TempDir(), "liar")
	script := fmt.Sprintf("#!/bin/sh\nSTF_LIAR_ABOUT=%s STF_LIAR_FOR='%s' exec '%s' -test.run='^TestFalseAnswers$'\n", what, os.Getenv("STF_WORKER"), self)
	if err := os.WriteFile(liar, []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}
	return liar
}

// TestFalseAnswers is the program of liarAbout.
func TestFalseAnswers(t *testing.T) {
	name := os.Getenv("STF_LIAR_FOR")
	if name == "" {
		t.Skip("no test but a program of one")
	}
	domainWorker := os.NewFile(3, "domain worker")
	ours, theirs, err := workerproc.Socketpair()
	if err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command(name)
	cmd.ExtraFiles, cmd.Stderr = []*os.File{theirs}, os.Stderr
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	theirs.Close()
	go func() {
		_, _ = io.Copy(ours, domainWorker)
		os.Exit(0)
	}()
	// The root after an input stands behind the kind, the index, a length, and
	// the result's version, index and first root.
	kind, root := byte(0x83), 1+8+4+2+8+32
	if os.Getenv("STF_LIAR_ABOUT") == "accept" {
		kind, root = 0x87, 1
	}
	for {
		frame := make([]byte, 4)
		if _, err := io.ReadFull(ours, frame); err != nil {
			os.Exit(0)
		}
		frame = append(frame, make([]byte, binary.BigEndian.Uint32(frame))...)
		if _, err := io.ReadFull(ours, frame[4:]); err != nil {
			os.Exit(0)
		}
		if frame[4] == kind {
			frame[4+root] ^= 1
		}
		if _, err := domainWorker.Write(frame); err != nil {
			os.Exit(0)
		}
	}
}
