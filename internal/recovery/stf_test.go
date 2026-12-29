package recovery

import (
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"github.com/zenon-network/go-zenon/common/types"
)

// spec is the state-transition function of these tests.
var spec = types.Hash{0xAA}

func stfPosition(height, batches uint64) Position {
	return Position{
		LastInputSeq: height * 10, PostStateRoot: types.Hash{0xEE, byte(height)}, MomentumHeight: height,
		MomentumHash: types.Hash{0xAA, byte(height)}, NextOrdinal: height * 5, NextBatchID: batches,
	}
}

// bases are the names of paths.
func bases(paths []string) (out []string) {
	for _, p := range paths {
		out = append(out, filepath.Base(p))
	}
	return out
}

// filesBetween names the files of the inputs from one stfPosition to
// another, when each momentum with a position had a commit.
func filesBetween(from, to Position) (out []string) {
	for _, p := range journaled {
		if p.LastInputSeq > from.LastInputSeq && p.LastInputSeq <= to.LastInputSeq {
			out = append(out, fmt.Sprint(p.LastInputSeq)+inputsExt)
		}
	}
	return out
}

// journaled are the positions of TestMoveAnchorSurvivesACrash.
var journaled = []Position{stfPosition(1, 1), stfPosition(3, 2), stfPosition(5, 4)}

// caughtUp is an STF whose CatchUp reaches want from wherever it starts,
// and notes where that was.
func caughtUp(anchor types.Hash, want Position, from *Position) *STF {
	return &STF{Genesis: types.Hash{1}, Anchor: anchor, CatchUp: func(at Position, records []BatchRecord, inputs []string) (types.Hash, error) {
		*from = at
		if got := fmt.Sprint(bases(inputs)); got != fmt.Sprint(filesBetween(at, want)) {
			return types.Hash{}, fmt.Errorf("input files %s", got)
		}
		if uint64(len(records)) != want.NextBatchID-at.NextBatchID {
			return types.Hash{}, errors.New("other records")
		}
		return want.PostStateRoot, nil
	}}
}

// TestMoveAnchorSurvivesACrash ends the STF worker while the anchor
// moves. The next one is at either root, and boot finds the position of
// each.
func TestMoveAnchorSurvivesACrash(t *testing.T) {
	l, err := NewLayout(t.TempDir(), 1)
	if err != nil {
		t.Fatal(err)
	}
	genesis := types.Hash{1}
	s := &STF{Genesis: genesis, Anchor: genesis}
	if err := s.fresh(l, spec); err != nil {
		t.Fatal(err)
	}
	positions := journaled
	s.WriteInputs = func(w io.Writer, from, last uint64) error {
		_, err := fmt.Fprintf(w, "%d to %d", from, last)
		return err
	}
	var last Position
	for _, p := range positions {
		if err := s.writeInputs(l, last, p); err != nil {
			t.Fatal(err)
		}
		if err := s.writeInputs(l, p, p); err != nil { // a commit without a new input
			t.Fatal(err)
		}
		if err := addPosition(l, p); err != nil {
			t.Fatal(err)
		}
		last = p
	}
	for name, want := range map[string]string{"10.jsonl": "0 to 10", "30.jsonl": "11 to 30", "50.jsonl": "31 to 50"} {
		if got, err := os.ReadFile(filepath.Join(l.Inputs, name)); err != nil || string(got) != want {
			t.Fatalf("%s = %q, %v, want %q", name, got, err, want)
		}
	}
	for id := range uint64(4) {
		if err := writeJSON(batchPath(l, id), BatchRecord{BatchID: id}, readFileMode); err != nil {
			t.Fatal(err)
		}
	}
	cursor := positions[2]

	died := errors.New("died")
	before := Position{}
	for _, to := range positions[:2] {
		if err := s.MoveAnchor(l, to, func() error { return died }); !errors.Is(err, died) {
			t.Fatalf("MoveAnchor = %v", err)
		}
		if s.at != before {
			t.Fatalf("the anchor moved to %+v without an answer", s.at)
		}
		for _, want := range []Position{before, to} {
			var from Position
			next := caughtUp(s.rootAt(want), cursor, &from)
			if err := next.restore(l, spec, cursor); err != nil || from != want {
				t.Fatalf("restore from root %s = %v from %+v, want from %+v", next.Anchor, err, from, want)
			}
		}
		if err := s.MoveAnchor(l, to, func() error { return nil }); err != nil {
			t.Fatal(err)
		}
		before = to
		if files, err := listInputs(l); err != nil || len(files) == 0 || files[0] <= to.LastInputSeq {
			t.Fatalf("files %v, %v with the anchor at input %d", files, err, to.LastInputSeq)
		}
	}

	var from Position
	for name, root := range map[string]types.Hash{"another root": {9}, "genesis, long after": genesis} {
		if err := caughtUp(root, cursor, &from).restore(l, spec, cursor); !errors.Is(err, ErrHalted) {
			t.Fatalf("restore from %s = %v, want ErrHalted", name, err)
		}
	}
	if err := caughtUp(positions[1].PostStateRoot, positions[0], &from).restore(l, spec, positions[0]); !errors.Is(err, ErrHalted) {
		t.Fatalf("restore to a position before the anchor = %v, want ErrHalted", err)
	}
	if err := caughtUp(before.PostStateRoot, cursor, &from).restore(l, types.Hash{0xAB}, cursor); !errors.Is(err, ErrHalted) {
		t.Fatalf("restore with another stfSpecHash = %v, want ErrHalted", err)
	}
	if err := (&STF{Genesis: genesis, Anchor: positions[0].PostStateRoot}).fresh(l, spec); !errors.Is(err, ErrHalted) {
		t.Fatalf("fresh with a state = %v, want ErrHalted", err)
	}
}

func TestNextAnchor(t *testing.T) {
	l, err := NewLayout(t.TempDir(), 1)
	if err != nil {
		t.Fatal(err)
	}
	for _, p := range []Position{stfPosition(1, 1), stfPosition(3, 2), stfPosition(5, 4), stfPosition(9, 6)} {
		if err := addPosition(l, p); err != nil {
			t.Fatal(err)
		}
	}
	for _, tc := range []struct {
		name           string
		at             Position
		deep, accepted uint64
		want           uint64 // the height of the position, 0 for none
	}{
		{"deep and accepted", Position{}, 5, 4, 5},
		{"deep and accepted, with more to come", Position{}, 8, 5, 5},
		{"one batch is not accepted", Position{}, 5, 3, 3},
		{"not deep enough", Position{}, 4, 4, 3},
		{"nothing is deep enough", Position{}, 0, 4, 0},
		{"nothing is accepted", Position{}, 9, 0, 0},
		{"there already", stfPosition(5, 4), 8, 5, 0},
		{"never back", stfPosition(5, 4), 5, 2, 0},
	} {
		s := &STF{at: tc.at}
		to, ok, err := s.NextAnchor(l, tc.deep, tc.accepted)
		if err != nil || ok != (tc.want != 0) || ok && to.MomentumHeight != tc.want {
			t.Errorf("%s: NextAnchor = %+v, %v, %v, want height %d", tc.name, to, ok, err, tc.want)
		}
	}

	// Without a window that ends at the cursor, only positions are known.
	cfg := Config{Layout: l, ConfirmationDepth: 2}
	deep := func(name string, cursor, want uint64, hash types.Hash) {
		t.Helper()
		m, ok, err := (&STF{}).Deep(cfg, stfPosition(cursor, 9))
		if err != nil || ok != (want != 0) || m.Height != want || ok && m.Hash != hash {
			t.Errorf("%s: Deep from height %d = %+v, %v, %v, want height %d", name, cursor, m, ok, err, want)
		}
	}
	for cursor, want := range map[uint64]uint64{1: 0, 2: 0, 3: 1, 4: 1, 9: 5, 10: 5, 11: 9} {
		deep("no window", cursor, want, types.Hash{0xAA, byte(want)})
	}
	var window []MomentumRef
	for h := uint64(7); h <= 9; h++ {
		window = append(window, MomentumRef{Height: h, Hash: types.Hash{0xAA, byte(h)}})
	}
	if err := writeMomentumWindow(l, window); err != nil {
		t.Fatal(err)
	}
	deep("in the window", 9, 7, types.Hash{0xAA, 7})
	cfg.ConfirmationDepth = 1
	deep("the window of a larger depth", 9, 7, types.Hash{0xAA, 7})
	cfg.ConfirmationDepth = 2
	deep("window of another cursor", 10, 5, types.Hash{0xAA, 5})
	if err := writeMomentumWindow(l, window[1:]); err != nil {
		t.Fatal(err)
	}
	deep("short window", 9, 5, types.Hash{0xAA, 5})
}

// TestRollbackBelowTheAnchorHalts asks for what no window leads to: a fork
// parent below the STF worker's anchor. Nothing may be removed then.
func TestRollbackBelowTheAnchorHalts(t *testing.T) {
	cfg := testConfig(t, 4)
	at, cursor := stfPosition(5, 1), stfPosition(9, 2)
	l := cfg.Layout
	genesis := types.Hash{1}
	s := &STF{Genesis: genesis, Anchor: genesis}
	if err := s.fresh(l, spec); err != nil {
		t.Fatal(err)
	}
	for _, p := range []Position{stfPosition(3, 1), at, cursor} {
		if err := addPosition(l, p); err != nil {
			t.Fatal(err)
		}
	}
	if err := s.MoveAnchor(l, at, func() error { return nil }); err != nil {
		t.Fatal(err)
	}
	if err := writeJSON(l.Cursor, cursor, privateFileMode); err != nil {
		t.Fatal(err)
	}
	for _, forkParent := range []uint64{4, 3, 1} {
		if _, err := (&STF{Genesis: genesis, Anchor: at.PostStateRoot}).rollback(cfg, forkParent); !errors.Is(err, ErrHalted) {
			t.Errorf("rollback to height %d = %v, want ErrHalted", forkParent, err)
		}
	}
	if got, found, err := ReadCursor(l); err != nil || !found || got != cursor {
		t.Errorf("cursor %+v, %v, %v, want %+v", got, found, err, cursor)
	}
}

// TestRollbackToGenesis rolls back to a fork parent below the first commit.
// A start after one that was cut short, with the cursor gone, ends there too.
func TestRollbackToGenesis(t *testing.T) {
	genesis := types.Hash{1}
	for _, cut := range []bool{false, true} {
		cfg := testConfig(t, 4)
		l := cfg.Layout
		if err := (&STF{Genesis: genesis, Anchor: genesis}).fresh(l, spec); err != nil {
			t.Fatal(err)
		}
		cursor := stfPosition(5, 1)
		if err := addPosition(l, cursor); err != nil {
			t.Fatal(err)
		}
		if err := writeJSON(batchPath(l, 0), BatchRecord{}, readFileMode); err != nil {
			t.Fatal(err)
		}
		if err := writeJSON(l.Cursor, cursor, privateFileMode); err != nil {
			t.Fatal(err)
		}
		s := &STF{Genesis: genesis, Anchor: genesis}
		rdy, err := Ready{Fresh: true}, error(nil)
		if cut {
			if err := errors.Join(os.Remove(l.Cursor), PruneAbove(l, Position{}, nil)); err != nil {
				t.Fatal(err)
			}
			err = s.fresh(l, spec) // what boot does without a cursor
		} else {
			rdy, err = s.rollback(cfg, 4)
		}
		if err != nil || !rdy.Fresh || s.at != (Position{}) {
			t.Fatalf("cut %v: %+v at %+v, %v, want a fresh start", cut, rdy, s.at, err)
		}
		if _, found, err := ReadCursor(l); err != nil || found {
			t.Fatalf("cut %v: a cursor is left: %v, %v", cut, found, err)
		}
		if _, ok, _ := ReadBatchRecord(l, 0); ok {
			t.Fatalf("cut %v: record 0 is left", cut)
		}
		if j, ok, err := readSTFJournal(l); err != nil || !ok || len(j.Positions) != 0 || j.Anchor != (Position{}) {
			t.Fatalf("cut %v: stf.json = %+v, %v, %v", cut, j, ok, err)
		}
	}
}

// withPositions is a domain directory whose stf.json names positions.
func withPositions(t *testing.T, positions ...Position) Layout {
	t.Helper()
	l, err := NewLayout(t.TempDir(), 1)
	if err != nil {
		t.Fatal(err)
	}
	for _, p := range positions {
		if err := addPosition(l, p); err != nil {
			t.Fatal(err)
		}
	}
	return l
}

func positionsOf(t *testing.T, l Layout) []Position {
	t.Helper()
	j, ok, err := readSTFJournal(l)
	if err != nil || !ok {
		t.Fatalf("stf.json: %v, %v", ok, err)
	}
	return j.Positions
}

// TestPositions adds, prunes and renumbers what stf.json holds.
func TestPositions(t *testing.T) {
	a, b, c := stfPosition(1, 1), stfPosition(3, 2), stfPosition(5, 4)
	// A commit that numbers the batches up to b anew ends at the same input.
	anew := b
	anew.NextBatchID = 3
	check := func(name string, l Layout, want ...Position) {
		t.Helper()
		if got := positionsOf(t, l); !slices.Equal(got, want) {
			t.Errorf("%s: %+v, want %+v", name, got, want)
		}
	}

	check("the first one twice", withPositions(t, a, a), a)
	check("the last one twice", withPositions(t, a, b, b), a, b)

	higher := b
	higher.MomentumHeight++
	inputs := a
	inputs.LastInputSeq++
	for _, tc := range []struct {
		name string
		at   Position
		has  []Position
		want []Position
	}{
		{"at the last", c, []Position{a, b, c}, []Position{a, b, c}},
		{"in between", b, []Position{a, b, c}, []Position{a, b}},
		{"a higher momentum with the same input", b, []Position{a, b, higher}, []Position{a, b}},
		{"a later input at the same momentum", a, []Position{a, inputs}, []Position{a}},
		{"batches numbered anew", b, []Position{a, b, anew}, []Position{a, b}},
		{"batches numbered anew, committed", anew, []Position{a, b, anew}, []Position{a, anew}},
		{"genesis", Position{}, []Position{a, b}, nil},
	} {
		l := withPositions(t, tc.has...)
		if err := prunePositions(l, tc.at); err != nil {
			t.Fatal(err)
		}
		check("prune, "+tc.name, l, tc.want...)
	}

	// A commit that replaces the batches from 2 on leaves the position in
	// front of them, and its own.
	l := withPositions(t, a, b, c, anew)
	if err := dropRenumbered(l, 2, anew); err != nil {
		t.Fatal(err)
	}
	check("replaced from batch 2", l, a, b, anew)

	if err := os.WriteFile(l.STF, []byte("{"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := prunePositions(l, a); err == nil {
		t.Error("prune with a damaged stf.json = nil")
	}
	if err := addPosition(l, a); err == nil {
		t.Error("add to a damaged stf.json = nil")
	}
}

// TestCatchUpNeverGoesBack refuses a position with a lower momentum or
// fewer batches than the anchor's.
func TestCatchUpNeverGoesBack(t *testing.T) {
	at := stfPosition(5, 4)
	for name, change := range map[string]func(*Position){
		"a lower momentum": func(p *Position) { p.MomentumHeight-- },
		"fewer batches":    func(p *Position) { p.NextBatchID-- },
	} {
		to := at
		change(&to)
		s := &STF{at: at, CatchUp: func(Position, []BatchRecord, []string) (types.Hash, error) { return to.PostStateRoot, nil }}
		if err := s.catchUp(withPositions(t), to); !errors.Is(err, ErrHalted) {
			t.Errorf("%s: %v, want ErrHalted", name, err)
		}
	}
}

// TestRollbackToTheForkParent keeps the position at the fork parent
// itself, and the inputs up to it.
func TestRollbackToTheForkParent(t *testing.T) {
	cfg := testConfig(t, 4)
	l := cfg.Layout
	if err := (&STF{}).fresh(l, spec); err != nil {
		t.Fatal(err)
	}
	for _, p := range journaled {
		if err := addPosition(l, p); err != nil {
			t.Fatal(err)
		}
		for id := range p.NextBatchID {
			rec := BatchRecord{BatchID: id, LastInputSeq: p.LastInputSeq}
			if _, ok, _ := ReadBatchRecord(l, id); !ok {
				if err := writeJSON(batchPath(l, id), rec, readFileMode); err != nil {
					t.Fatal(err)
				}
			}
		}
	}
	if err := writeJSON(l.Cursor, journaled[2], privateFileMode); err != nil {
		t.Fatal(err)
	}
	var window []MomentumRef
	for h := uint64(1); h <= 5; h++ {
		window = append(window, MomentumRef{Height: h, Hash: types.Hash{0xAA, byte(h)}})
	}
	if err := writeMomentumWindow(l, window); err != nil {
		t.Fatal(err)
	}
	to := journaled[1]
	cfg.STF = &STF{CatchUp: func(_ Position, records []BatchRecord, _ []string) (types.Hash, error) {
		if len(records) != int(to.NextBatchID) {
			return types.Hash{}, fmt.Errorf("%d records", len(records))
		}
		return to.PostStateRoot, nil
	}}
	rdy, err := cfg.STF.rollback(cfg, to.MomentumHeight)
	if err != nil || rdy.Position != to || rdy.Fresh {
		t.Fatalf("rollback to height %d = %+v, %v, want %+v", to.MomentumHeight, rdy, err, to)
	}
	if got := positionsOf(t, l); !slices.Equal(got, journaled[:2]) {
		t.Fatalf("positions %+v, want %+v", got, journaled[:2])
	}
	if at, found, err := ReadCursor(l); err != nil || !found || at != to {
		t.Fatalf("cursor %+v, %v, %v, want %+v", at, found, err, to)
	}
}

// TestKeepFrom takes the records the STF worker needs out of a prune.
func TestKeepFrom(t *testing.T) {
	for _, tc := range []struct {
		from         uint64
		have         bool
		first        uint64
		wantBelow    []uint64
		wantHave     bool
		wantFirst    uint64
		wantDAHashes int
	}{
		{0, false, 0, []uint64{}, true, 3, 0},
		{4, false, 0, []uint64{3}, true, 4, 1},
		{4, true, 9, []uint64{3}, true, 4, 1},
		{4, true, 2, []uint64{3}, true, 2, 1},
		{6, true, 9, []uint64{3, 4, 5}, true, 9, 3},
		{6, false, 0, []uint64{3, 4, 5}, false, 0, 3},
	} {
		s := batchScan{below: []uint64{5, 3, 4}, belowDA: map[uint64]types.Hash{3: {}, 4: {}, 5: {}}, haveRecords: tc.have, firstRecord: tc.first}
		s.keepFrom(tc.from)
		slices.Sort(s.below)
		if !slices.Equal(s.below, tc.wantBelow) || s.haveRecords != tc.wantHave || s.firstRecord != tc.wantFirst || len(s.belowDA) != tc.wantDAHashes {
			t.Errorf("keepFrom(%d) with first %d, %v: %+v", tc.from, tc.first, tc.have, s)
		}
	}
}
