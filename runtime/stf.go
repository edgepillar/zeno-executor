package runtime

import (
	"bytes"
	"errors"
	"fmt"
	"time"

	"github.com/zenon-network/go-zenon/common/types"

	"github.com/Zeno-L2/zeno-executor/internal/batch"
	"github.com/Zeno-L2/zeno-executor/internal/codec"
	"github.com/Zeno-L2/zeno-executor/internal/ledger"
	"github.com/Zeno-L2/zeno-executor/internal/recovery"
	"github.com/Zeno-L2/zeno-executor/internal/stfworker"
)

// acceptKey is what the choice of the STF worker's next anchor depends
// on.
type acceptKey struct {
	next     uint64 // the batches below it are accepted, matched and committed
	consumed uint64 // the height of the last consumed momentum
}

// acceptStep moves the STF worker's anchor to the newest committed
// position that is ConfirmationDepth below the last consumed momentum and
// whose batches Settlement had accepted by there, as this executor has
// them (recovery.STF.NextAnchor). A read of Settlement that fails leaves
// the anchor where it is until the next pass.
func (l *loop) acceptStep() error {
	stf, rec, layout := l.stf, l.rcfg.STF, l.rcfg.Layout
	if stf == nil || stf.Busy() {
		return nil
	}
	recent, depth := l.follower.RecentMomenta(), l.cfg.ConfirmationDepth
	key := acceptKey{next: min(l.checked, l.pos.NextBatchID), consumed: l.pos.MomentumHeight}
	if n := len(recent); n > 0 {
		key.consumed = recent[n-1].Height
	}
	if key == l.asked || key.consumed <= depth {
		return nil
	}

	// The momentum to ask at is one this run consumed or, right after a
	// start, the one of a committed position.
	deep := ledger.ConsumedMomentum{}
	if n := uint64(len(recent)); n > depth {
		deep = recent[n-1-depth]
	} else if p, ok, err := rec.PositionBelow(layout, key.consumed-depth); err != nil {
		return err
	} else if ok {
		deep = ledger.ConsumedMomentum{Height: p.MomentumHeight, Hash: p.MomentumHash}
	}
	to, ok, err := rec.NextAnchor(layout, deep.Height, key.next)
	if err != nil {
		return err
	}
	if ok {
		accepted, err := l.cfg.Cursor.AcceptedAt(l.cfg.DomainID, deep.Height, deep.Hash)
		if errors.Is(err, recovery.ErrHalted) {
			return err
		}
		if err != nil {
			return nil
		}
		if to, ok, err = rec.NextAnchor(layout, deep.Height, min(key.next, accepted)); err != nil {
			return err
		}
	}
	if ok {
		accept := func() error { return stf.Accept(to.PostStateRoot, to.LastInputSeq) }
		if err := rec.MoveAnchor(layout, to, accept); err != nil {
			if errors.Is(err, stfworker.ErrFault) {
				return halt(err)
			}
			return err
		}
	}
	l.asked = key
	return nil
}

// catchUp applies the batches records holds to the STF worker, which is
// at the position from: recovery.STF.CatchUp.
func (c Config) catchUp(stf *batch.STF, executor types.Address, bundles *recovery.BundleStore, receipts *recovery.ReceiptStore, from recovery.Position, records []recovery.BatchRecord) (types.Hash, error) {
	lc := ledger.Config{
		DomainID:          c.DomainID,
		ConfirmationDepth: c.ConfirmationDepth,
		StartHeight:       from.MomentumHeight + 1,
		StartOrdinal:      from.NextOrdinal,
		StartTrail:        from.Trail,
		StartHash:         from.MomentumHash,
		MaxBufferedInputs: commitInputInterval,
		Source:            c.Momenta,
		Assignments:       c.Assignments,
		Configs:           c.Configs,
	}
	follower, err := ledger.New(lc)
	if err != nil {
		return types.Hash{}, err
	}
	stf.StartAt(from.Trail.ChainValue)

	driver, err := batch.New(batch.Config{
		DomainID:     c.DomainID,
		ExecutorID:   executor,
		STF:          stf,
		Inputs:       follower,
		Bundles:      bundles,
		Receipts:     receipts,
		FirstBatchID: from.NextBatchID,
		OnApplied:    c.OnProgress,
	})
	if err != nil {
		return types.Hash{}, err
	}
	for _, rec := range records {
		var b batch.Batch
		follower.LimitReadAhead(rec.LastInputSeq, true)
		err := c.retrySource(func() error {
			var ok bool
			var err error
			b, ok, err = driver.NextBatchTo(rec.LastInputSeq)
			if err == nil && !ok {
				err = fmt.Errorf("%w: the confirmed chain ends before input %d", recovery.ErrSourceUnavailable, rec.LastInputSeq)
			}
			return err
		})
		if err != nil {
			return types.Hash{}, catchUpErr(fmt.Errorf("batch %d again: %w", rec.BatchID, err))
		}
		enc, err := b.Commitment.Encode()
		if err != nil {
			return types.Hash{}, err
		}
		if !bytes.Equal(enc, rec.Commitment) {
			return types.Hash{}, fmt.Errorf("batch %d applied again has another commitment than its record", rec.BatchID)
		}
	}
	return stf.Root(), nil
}

// RetryCaps returns src with each failed read tried again under policy.
// The STF worker waits for the answer in the middle of an input, and one
// it does not get ends it and the run. The next start applies every
// batch since the durable root again, with all their reads, so a node
// that fails now and then must not cost a start each time.
func RetryCaps(src ledger.CapProver, policy recovery.RetryPolicy) ledger.CapProver {
	return retryCaps{src, policy.WithDefaults()}
}

type retryCaps struct {
	src    ledger.CapProver
	policy recovery.RetryPolicy
}

func (r retryCaps) ProveCaps(domainID uint32, height uint64, hash types.Hash, assets []codec.AssetID) (ledger.CapRead, error) {
	for attempt := 1; ; attempt++ {
		read, err := r.src.ProveCaps(domainID, height, hash, assets)
		if err == nil || errors.Is(err, recovery.ErrHalted) || attempt >= r.policy.SourceAttempts {
			return read, err
		}
		time.Sleep(r.policy.SourceInterval)
	}
}

// retrySource runs fn again while its error is a source outage, under
// the configured policy.
func (c Config) retrySource(fn func() error) error {
	policy := c.Retry.WithDefaults()
	for attempt := 1; ; attempt++ {
		err := fn()
		switch {
		case err == nil, errors.Is(err, recovery.ErrHalted):
			return err
		case !errors.Is(err, ledger.ErrSourceRead) && !errors.Is(err, recovery.ErrSourceUnavailable):
			return err
		case attempt >= policy.SourceAttempts:
			return fmt.Errorf("%w: %d times in a row: %w", recovery.ErrSourceUnavailable, attempt, err)
		}
		time.Sleep(policy.SourceInterval)
	}
}

// applyErr turns an error of a re-cut into the run's. A halt it is
// unless the store, the STF worker or, while that applies the inputs
// again, L1 failed.
func applyErr(err error) error {
	switch {
	case errors.Is(err, recovery.ErrHalted), errors.Is(err, batch.ErrStore), errors.Is(err, stfworker.ErrGone):
		return err
	case errors.Is(err, ledger.ErrCapRead):
		return fmt.Errorf("%w: %w", recovery.ErrSourceUnavailable, err)
	}
	return halt(err)
}

// catchUpErr marks the errors a restart may not meet again.
func catchUpErr(err error) error {
	switch {
	case errors.Is(err, recovery.ErrHalted), errors.Is(err, recovery.ErrSourceUnavailable):
		return err
	case errors.Is(err, ledger.ErrCapRead):
		return fmt.Errorf("%w: %w", recovery.ErrSourceUnavailable, err)
	case errors.Is(err, stfworker.ErrGone), errors.Is(err, batch.ErrStore):
		return fmt.Errorf("%w: %w", recovery.ErrTransient, err)
	}
	return err
}
