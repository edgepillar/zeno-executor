package recovery

import (
	"errors"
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

// caughtUp is an STF whose CatchUp reaches want from wherever it starts,
// and notes where that was.
func caughtUp(anchor types.Hash, want Position, from *Position) *STF {
	return &STF{Genesis: types.Hash{1}, Anchor: anchor, CatchUp: func(at Position, records []BatchRecord) (types.Hash, error) {
		*from = at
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
	positions := []Position{stfPosition(1, 1), stfPosition(3, 2), stfPosition(5, 4)}
	for _, p := range positions {
		if err := addPosition(l, p); err != nil {
			t.Fatal(err)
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
	for deep, want := range map[uint64]uint64{0: 0, 1: 1, 2: 1, 8: 5, 9: 9, 20: 9} {
		p, ok, err := (&STF{}).PositionBelow(l, deep)
		if err != nil || ok != (want != 0) || p.MomentumHeight != want {
			t.Errorf("PositionBelow(%d) = %+v, %v, %v, want height %d", deep, p, ok, err, want)
		}
	}
}

// TestRollbackBelowTheAnchorStartsOver rolls back to a fork parent below
// the STF worker's anchor. The domain goes back to genesis, and so does
// one whose rollback was cut short after it had removed the cursor.
func TestRollbackBelowTheAnchorStartsOver(t *testing.T) {
	genesis := types.Hash{1}
	for _, cut := range []bool{false, true} {
		cfg := testConfig(t, 4)
		l := cfg.Layout
		s := &STF{Genesis: genesis, Anchor: genesis}
		if err := s.fresh(l, spec); err != nil {
			t.Fatal(err)
		}
		at, cursor := stfPosition(5, 1), stfPosition(9, 2)
		for _, p := range []Position{at, cursor} {
			if err := addPosition(l, p); err != nil {
				t.Fatal(err)
			}
		}
		if err := s.MoveAnchor(l, at, func() error { return nil }); err != nil {
			t.Fatal(err)
		}
		for id := range uint64(2) {
			if err := writeJSON(batchPath(l, id), BatchRecord{BatchID: id}, readFileMode); err != nil {
				t.Fatal(err)
			}
		}
		if err := writeJSON(l.Cursor, cursor, privateFileMode); err != nil {
			t.Fatal(err)
		}

		over := 0
		cfg.STF = &STF{Genesis: genesis, Anchor: at.PostStateRoot, StartOver: func() (types.Hash, error) {
			if over++; cut && over == 1 {
				return types.Hash{}, ErrTransient
			}
			return genesis, nil
		}}
		rdy, err := cfg.STF.rollback(cfg, 4)
		if cut {
			if !errors.Is(err, ErrTransient) || errors.Is(err, ErrHalted) {
				t.Fatalf("rollback = %v, want ErrTransient", err)
			}
			if _, found, err := ReadCursor(l); err != nil || found {
				t.Fatalf("cursor found %v, %v after the cut", found, err)
			}
			err, rdy = cfg.STF.fresh(l, spec), Ready{Fresh: true} // what the next boot does
		}
		if err != nil || !rdy.Fresh || cfg.STF.at != (Position{}) {
			t.Fatalf("cut %v: %+v at %+v, %v, want a fresh start", cut, rdy, cfg.STF.at, err)
		}
		if _, ok, _ := ReadBatchRecord(l, 0); ok {
			t.Fatal("record 0 is left")
		}
		if j, ok, err := readSTFJournal(l); err != nil || !ok || len(j.Positions) != 0 || j.Anchor != (Position{}) {
			t.Fatalf("stf.json = %+v, %v, %v", j, ok, err)
		}
	}
}
