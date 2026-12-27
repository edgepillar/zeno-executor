package recovery

import (
	"errors"
	"testing"

	"github.com/zenon-network/go-zenon/common/types"
)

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
	if err := s.fresh(l); err != nil {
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
			if err := next.restore(l, cursor); err != nil || from != want {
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
		if err := caughtUp(root, cursor, &from).restore(l, cursor); !errors.Is(err, ErrHalted) {
			t.Fatalf("restore from %s = %v, want ErrHalted", name, err)
		}
	}
	if err := caughtUp(positions[1].PostStateRoot, positions[0], &from).restore(l, positions[0]); !errors.Is(err, ErrHalted) {
		t.Fatalf("restore to a position before the anchor = %v, want ErrHalted", err)
	}
	if err := (&STF{Genesis: genesis, Anchor: positions[0].PostStateRoot}).fresh(l); !errors.Is(err, ErrHalted) {
		t.Fatalf("fresh with a state = %v, want ErrHalted", err)
	}
}

func TestNextAnchor(t *testing.T) {
	l, err := NewLayout(t.TempDir(), 1)
	if err != nil {
		t.Fatal(err)
	}
	cfg := Config{Layout: l, ConfirmationDepth: 4}
	for _, p := range []Position{stfPosition(1, 1), stfPosition(3, 2), stfPosition(5, 4), stfPosition(9, 6)} {
		if err := addPosition(l, p); err != nil {
			t.Fatal(err)
		}
	}
	for _, tc := range []struct {
		name         string
		at           Position
		height, next uint64
		since        uint64 // the height at which the batches below next were accepted
		want         uint64 // the height of the position, 0 for none
	}{
		{"deep and accepted", Position{}, 9, 4, 5, 5},
		{"one batch is not accepted", Position{}, 9, 3, 5, 3},
		{"not deep enough", Position{}, 8, 4, 3, 3},
		{"nothing is deep enough", Position{}, 4, 4, 1, 0},
		{"nothing is accepted", Position{}, 9, 0, 0, 0},
		{"accepted above the newest deep position", Position{}, 12, 4, 6, 0},
		{"accepted at the newest deep position", Position{}, 12, 4, 5, 5},
		{"there already", stfPosition(5, 4), 9, 5, 5, 0},
		{"never back", stfPosition(5, 4), 9, 2, 5, 0},
	} {
		s := &STF{at: tc.at}
		accepted := func(height uint64) uint64 {
			if height < tc.since {
				return 0
			}
			return tc.next
		}
		to, ok, err := s.NextAnchor(cfg, stfPosition(tc.height, 9), accepted)
		if err != nil || ok != (tc.want != 0) || ok && to.MomentumHeight != tc.want {
			t.Errorf("%s: NextAnchor = %+v, %v, %v, want height %d", tc.name, to, ok, err, tc.want)
		}
	}
}
