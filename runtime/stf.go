package runtime

import (
	"bytes"
	"errors"
	"fmt"
	"time"

	"github.com/zenon-network/go-zenon/common/types"
	"github.com/zenon-network/go-zenon/vm/embedded/definition"

	"github.com/Zeno-L2/zeno-executor/internal/batch"
	"github.com/Zeno-L2/zeno-executor/internal/codec"
	"github.com/Zeno-L2/zeno-executor/internal/ledger"
	"github.com/Zeno-L2/zeno-executor/internal/recovery"
	"github.com/Zeno-L2/zeno-executor/internal/stfworker"
)

// acceptKey is what the choice of the STF worker's next anchor depends
// on.
type acceptKey struct {
	next   uint64 // the batches below it are accepted, matched and committed
	height uint64 // the cursor's momentum height
}

// acceptStep moves the STF worker's anchor to the newest committed
// position that is ConfirmationDepth below the cursor and whose batches
// Settlement had accepted by there, as this executor has them
// (recovery.STF.NextAnchor). A read of Settlement that fails leaves the
// anchor where it is until the next pass.
//
// The state at that depth only says how many batches it has. That they are
// this executor's was read before, maybe on a chain that is gone by now
// (unlessReplaced). The anchor cannot move back, so acceptStep compares
// them again before it moves, and ends the run when they are others.
func (l *loop) acceptStep() error {
	stf, rec, layout := l.stf, l.rcfg.STF, l.rcfg.Layout
	if stf == nil || stf.Busy() {
		return nil
	}
	key := acceptKey{next: min(l.checked, l.pos.NextBatchID), height: l.pos.MomentumHeight}
	if key == l.asked {
		return nil
	}
	deep, ok, err := rec.Deep(l.rcfg, l.pos)
	if err != nil {
		return err
	}
	var to recovery.Position
	if ok {
		if to, ok, err = rec.NextAnchor(layout, deep.Height, key.next); err != nil {
			return err
		}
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
		var away error
		same, err := l.stillAccepted(rec.Anchored(), to.NextBatchID, func(id uint64) ([]*definition.BatchEntry, error) {
			_, entries, err := l.cfg.Cursor.AcceptedEntries(l.cfg.DomainID, id)
			if err != nil && !errors.Is(err, recovery.ErrHalted) {
				away = err
			}
			return entries, err
		})
		if away != nil {
			return nil
		}
		if err != nil {
			return err
		}
		if !same {
			return errReplaced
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
// at the position from, with the inputs in files: recovery.STF.CatchUp.
func (c Config) catchUp(stf *batch.STF, executor types.Address, bundles *recovery.BundleStore, receipts *recovery.ReceiptStore, from recovery.Position, records []recovery.BatchRecord, files []string) (types.Hash, error) {
	stf.StartAt(from.Trail.ChainValue)
	inputs := stf.StoredInputs(files)
	defer inputs.Close()
	driver, err := batch.New(batch.Config{
		DomainID:     c.DomainID,
		ExecutorID:   executor,
		STF:          stf,
		Inputs:       inputs,
		Bundles:      bundles,
		Receipts:     receipts,
		FirstBatchID: from.NextBatchID,
		OnApplied:    c.OnProgress,
	})
	if err != nil {
		return types.Hash{}, err
	}
	for _, rec := range records {
		b, ok, err := driver.NextBatchTo(rec.LastInputSeq)
		if err == nil && !ok {
			err = fmt.Errorf("the stored inputs end before input %d", rec.LastInputSeq)
		}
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
