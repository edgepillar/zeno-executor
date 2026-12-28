package recovery

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"

	"github.com/zenon-network/go-zenon/common/types"
)

// STF is the state of a domain whose STF worker holds it. The STF worker
// has one durable root, its anchor. It is there after every start, and
// the executor's cursor is ahead of it by the batches committed since.
// So where the Go STF loads a snapshot, boot applies those batches
// again, each up to the last input its record names. The same batches
// come out, and one that was sent to Settlement before the restart is
// still this executor's own.
//
// The anchor is always at a committed position, which says where on L1
// the inputs after it begin. stf.json holds those positions, from the
// anchor on.
type STF struct {
	Genesis types.Hash // the STF worker's own genesis root
	Anchor  types.Hash // the durable root it started from
	// CatchUp applies the batches of records to the STF worker, which is
	// at the position from, the zero Position at genesis. It reads their
	// inputs from L1 and returns the root it ends at. An error is a
	// consistency fault unless it wraps ErrSourceUnavailable or
	// ErrTransient.
	CatchUp func(from Position, records []BatchRecord) (types.Hash, error)
	// StartOver ends the STF worker, removes its state and starts it
	// again, and returns the root it is at then. It is called when
	// nothing is committed, where the Go STF drops every snapshot.
	StartOver func() (types.Hash, error)

	// at is the position of the STF worker's anchor.
	at Position
}

// ErrTransient marks an error of CatchUp that a restart may not meet
// again: the STF worker ended, or a file could not be written.
var ErrTransient = errors.New("recovery: transient")

// stfJournal is stf.json. It is written before the STF worker is asked
// to accept the root of Anchor, so after a crash the STF worker is there
// or still at Before. Both are zero at genesis. Positions are the
// committed positions from Before on, oldest first.
type stfJournal struct {
	// STFSpecHash is the state-transition function that made the state,
	// as every snapshot of the Go STF names it.
	STFSpecHash types.Hash `json:"stfSpecHash"`
	Anchor      Position   `json:"anchor"`
	Before      Position   `json:"before"`
	Positions   []Position `json:"positions"`
}

// maxJournalSize bounds stf.json. A position takes about 600 bytes, and
// one is written per commit since the anchor.
const maxJournalSize = 64 << 20

func readSTFJournal(l Layout) (stfJournal, bool, error) {
	var j stfJournal
	ok, err := readJSON(l.STF, maxJournalSize, &j)
	if err != nil {
		return stfJournal{}, false, fmt.Errorf("recovery: read %s: %w", filepath.Base(l.STF), err)
	}
	return j, ok, nil
}

func writeSTFJournal(l Layout, j stfJournal) error {
	if err := writeJSON(l.STF, j, privateFileMode); err != nil {
		return fmt.Errorf("%w: write %s: %w", ErrTransient, filepath.Base(l.STF), err)
	}
	return nil
}

// addPosition records the position a commit is about to write as the
// cursor.
func addPosition(l Layout, pos Position) error {
	j, _, err := readSTFJournal(l)
	if err != nil {
		return err
	}
	if n := len(j.Positions); n > 0 && j.Positions[n-1] == pos {
		return nil
	}
	j.Positions = append(j.Positions, pos)
	return writeSTFJournal(l, j)
}

// dropPositions removes the positions drop names from stf.json, when
// there is one.
func dropPositions(l Layout, drop func(Position) bool) error {
	j, ok, err := readSTFJournal(l)
	if err != nil || !ok {
		return err
	}
	kept := make([]Position, 0, len(j.Positions))
	for _, p := range j.Positions {
		if !drop(p) {
			kept = append(kept, p)
		}
	}
	if len(kept) == len(j.Positions) {
		return nil
	}
	j.Positions = kept
	return writeSTFJournal(l, j)
}

// prunePositions is PruneAbove for the positions: a crash before a
// cursor write, or a rollback, leaves them above pos. One that ends at
// pos's input and is not pos is of a commit that numbered the batches
// anew and did not finish.
func prunePositions(l Layout, pos Position) error {
	return dropPositions(l, func(p Position) bool {
		return p.MomentumHeight > pos.MomentumHeight || p.LastInputSeq > pos.LastInputSeq ||
			p.LastInputSeq == pos.LastInputSeq && p != pos
	})
}

// fresh starts a domain that has committed nothing. After a rollback to
// genesis, or one that was cut short, the STF worker still has its old
// state.
func (s *STF) fresh(l Layout, spec types.Hash) error {
	if s.Anchor != s.Genesis && s.StartOver != nil {
		enter("the STF worker starts over")
		root, err := s.StartOver()
		if err != nil {
			return err
		}
		s.Anchor = root
	}
	if s.Anchor != s.Genesis {
		return halted("nothing is committed and the STF worker is at root %s: "+resyncRemedy, s.Anchor, l.Root)
	}
	s.at = Position{}
	return writeSTFJournal(l, stfJournal{STFSpecHash: spec})
}

// rootAt is the STF worker's root at the position p of its anchor.
func (s *STF) rootAt(p Position) types.Hash {
	if p.MomentumHeight == 0 {
		return s.Genesis
	}
	return p.PostStateRoot
}

// locate finds the position the STF worker's anchor stands for. A root
// alone does not say it: a state can come back.
func (s *STF) locate(l Layout, spec types.Hash) (stfJournal, error) {
	j, ok, err := readSTFJournal(l)
	if err != nil {
		return stfJournal{}, err
	}
	switch {
	case !ok:
		return stfJournal{}, halted("the domain directory has no %s, so a Go STF built its state: "+resyncRemedy, filepath.Base(l.STF), l.Root)
	case j.STFSpecHash != spec:
		return stfJournal{}, halted("the STF worker's state is of stfSpecHash %s, not %s", j.STFSpecHash, spec)
	case s.Anchor == s.rootAt(j.Anchor):
		s.at = j.Anchor
	case s.Anchor == s.rootAt(j.Before):
		s.at = j.Before
	default:
		return stfJournal{}, halted("the STF worker is at root %s, neither at the last accepted root %s nor at the one before, %s: "+resyncRemedy, s.Anchor, s.rootAt(j.Anchor), s.rootAt(j.Before), l.Root)
	}
	return j, nil
}

// restore brings the STF worker from its anchor to the committed
// position pos.
func (s *STF) restore(l Layout, spec types.Hash, pos Position) error {
	if _, err := s.locate(l, spec); err != nil {
		return err
	}
	return s.catchUp(l, pos)
}

func (s *STF) catchUp(l Layout, pos Position) error {
	if s.at.MomentumHeight > pos.MomentumHeight || s.at.NextBatchID > pos.NextBatchID {
		return halted("the STF worker's durable root is at momentum %d after %d batches, past the position to resume from, momentum %d after %d batches: "+resyncRemedy, s.at.MomentumHeight, s.at.NextBatchID, pos.MomentumHeight, pos.NextBatchID, l.Root)
	}
	var records []BatchRecord
	for id := s.at.NextBatchID; id < pos.NextBatchID; id++ {
		rec, ok, err := ReadBatchRecord(l, id)
		if err != nil {
			return err
		}
		if !ok {
			return halted("the record of batch %d is missing, which the STF worker has to apply again: "+resyncRemedy, id, l.Root)
		}
		records = append(records, rec)
	}
	enter(fmt.Sprintf("CATCH_UP %d batches", len(records)))
	root, err := s.CatchUp(s.at, records)
	if err != nil {
		return err
	}
	if root != pos.PostStateRoot {
		return halted("the STF worker is at root %s after %d batches, not at the committed %s: "+resyncRemedy, root, pos.NextBatchID, pos.PostStateRoot, l.Root)
	}
	return nil
}

// rollback is Rollback with an STF worker. The STF worker has no state
// before its anchor. A reorg that goes below that is deeper than
// NextAnchor allows for, and takes the domain back to genesis, as it does
// when no snapshot of the Go STF is old enough.
func (s *STF) rollback(cfg Config, forkParent uint64) (Ready, error) {
	l := cfg.Layout
	j, err := s.locate(l, cfg.STFSpecHash)
	if err != nil {
		return Ready{}, err
	}
	var to Position
	for _, p := range j.Positions {
		if p.MomentumHeight <= forkParent {
			to = p
		}
	}
	if to.MomentumHeight == 0 || to.MomentumHeight < s.at.MomentumHeight {
		enter("ROLLBACK to genesis")
		beforeRollbackCursor()
		if err := os.Remove(l.Cursor); err != nil && !errors.Is(err, os.ErrNotExist) {
			return Ready{}, fmt.Errorf("recovery: remove cursor: %w", err)
		}
		if err := syncDir(filepath.Dir(l.Cursor)); err != nil {
			return Ready{}, fmt.Errorf("recovery: sync the cursor's directory: %w", err)
		}
		if err := PruneAbove(l, Position{}, cfg.progress(0)); err != nil {
			return Ready{}, err
		}
		return Ready{Fresh: true}, s.fresh(l, cfg.STFSpecHash)
	}
	enter(fmt.Sprintf("ROLLBACK to momentum height %d", to.MomentumHeight))
	if err := s.catchUp(l, to); err != nil {
		return Ready{}, err
	}
	beforeRollbackCursor()
	if err := writeJSON(l.Cursor, to, privateFileMode); err != nil {
		return Ready{}, fmt.Errorf("recovery: write cursor: %w", err)
	}
	if err := PruneAbove(l, to, cfg.progress(to.LastInputSeq)); err != nil {
		return Ready{}, err
	}
	return Ready{Position: to}, anchorWindow(l, to)
}

// NextAnchor returns the newest position the STF worker's anchor may
// move to, and false when that is where it is: one at or below the
// momentum height deep, all of whose batches are among the first accepted
// ones. The caller takes for deep a momentum ConfirmationDepth below the
// last one it consumed, and for accepted how many batches Settlement had
// accepted in the state of that momentum, as this executor has them.
//
// The STF worker cannot return to a root before its anchor. The executor
// consumes a momentum when it is ConfirmationDepth deep, so what the
// anchor rests on, its inputs and that its batches are accepted, is twice
// as deep. A deeper reorg ends in a rollback to genesis, or in a halt when
// only an acceptance is gone.
//
// A batch that is not accepted can be cut anew, and a position after it
// is then gone.
func (s *STF) NextAnchor(l Layout, deep, accepted uint64) (Position, bool, error) {
	j, _, err := readSTFJournal(l)
	if err != nil {
		return Position{}, false, err
	}
	to := s.at
	for _, p := range j.Positions {
		if p.MomentumHeight <= deep && p.NextBatchID <= accepted && p.MomentumHeight > to.MomentumHeight {
			to = p
		}
	}
	return to, to != s.at, nil
}

// PositionBelow is the newest position since the anchor at or below the
// momentum height deep.
func (s *STF) PositionBelow(l Layout, deep uint64) (Position, bool, error) {
	j, _, err := readSTFJournal(l)
	if err != nil {
		return Position{}, false, err
	}
	var at Position
	for _, p := range j.Positions {
		if p.MomentumHeight <= deep {
			at = p
		}
	}
	return at, at.MomentumHeight != 0, nil
}

// Anchored is how many batches the STF worker's anchor holds. None of
// them can be cut anew.
func (s *STF) Anchored() uint64 { return s.at.NextBatchID }

// MoveAnchor makes the position to the STF worker's anchor through
// accept, which returns once it is durable. It writes down where the
// anchor goes first, so a boot after a crash in between knows both ends.
func (s *STF) MoveAnchor(l Layout, to Position, accept func() error) error {
	j, _, err := readSTFJournal(l)
	if err != nil {
		return err
	}
	j.Before, j.Anchor = s.at, to
	first := 0
	for i, p := range j.Positions {
		if p == s.at {
			first = i
		}
	}
	j.Positions = j.Positions[first:]
	if err := writeSTFJournal(l, j); err != nil {
		return err
	}
	if err := accept(); err != nil {
		return err
	}
	s.at = to
	return nil
}

// keepFrom takes the records from batch id up out of those a prune
// removes: the STF worker's next start applies them again.
func (s *batchScan) keepFrom(id uint64) {
	kept := s.below[:0]
	for _, b := range s.below {
		if b < id {
			kept = append(kept, b)
			continue
		}
		delete(s.belowDA, b)
		if !s.haveRecords || b < s.firstRecord {
			s.firstRecord, s.haveRecords = b, true
		}
	}
	s.below = kept
}
