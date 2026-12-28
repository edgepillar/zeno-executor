package batch

import (
	"bytes"
	"errors"
	"fmt"

	"github.com/zenon-network/go-zenon/common/trie"
	"github.com/zenon-network/go-zenon/common/types"

	"github.com/Zeno-L2/zeno-executor/domain"
	"github.com/Zeno-L2/zeno-executor/internal/codec"
	"github.com/Zeno-L2/zeno-executor/internal/ledger"
	"github.com/Zeno-L2/zeno-executor/internal/stfworker"
)

// STF executes a domain's inputs in an STF worker, in place of
// Config.Domain and Config.Store. It outlives the drivers that use it:
// boot catches the STF worker up through one driver, and the run goes
// on with another.
//
// The STF worker holds roots only at the ends of batches. So a batch
// that is cut anew, because Settlement accepted another one over the
// same inputs, is applied again, where the Go STF only puts its records
// together anew. STF keeps every input above the STF worker's anchor
// for that. They are at most those of the batches Settlement has not
// accepted, and of the momenta a rollback may take back.
type STF struct {
	worker   *stfworker.Worker
	domainID uint32
	caps     ledger.CapProver

	// root and chain are the state root and the input chain value after
	// the last batch, or after the last input while a session is open.
	root  types.Hash
	chain types.Hash
	open  bool

	// held is every executed input above the anchor, by its index.
	held map[uint64]heldInput
}

// heldInput is an input with the chain value before it.
type heldInput struct {
	in     ledger.Input
	before types.Hash
}

// NewSTF returns the STF of domainID over worker. Its state is the
// worker's anchor, and chain is the input chain value there.
func NewSTF(worker *stfworker.Worker, domainID uint32, caps ledger.CapProver) (*STF, error) {
	if worker == nil || caps == nil {
		return nil, errors.New("batch: an STF needs an STF worker and a source of proven caps")
	}
	return &STF{worker: worker, domainID: domainID, caps: caps, root: worker.Hello().Anchor, held: map[uint64]heldInput{}}, nil
}

// StartAt sets the input chain value at the STF worker's anchor.
func (s *STF) StartAt(chain types.Hash) { s.chain = chain }

// InputChain is the input chain value after the last input applied.
func (s *STF) InputChain() types.Hash { return s.chain }

// Root is the state root after the last input applied.
func (s *STF) Root() types.Hash { return s.root }

// Genesis is the STF worker's own genesis root.
func (s *STF) Genesis() types.Hash { return s.worker.Hello().Genesis }

// Anchor is the durable root the STF worker started from.
func (s *STF) Anchor() types.Hash { return s.worker.Hello().Anchor }

// Accept makes root, the post-state root of the batch that ends with
// the input last, durable, and forgets the inputs up to it: no batch is
// cut anew below an accepted one.
func (s *STF) Accept(root types.Hash, last uint64) error {
	if s.open {
		return errors.New("batch: accept while a batch is under way")
	}
	if err := s.worker.Accept(root); err != nil {
		return err
	}
	for index := range s.held {
		if index <= last {
			delete(s.held, index)
		}
	}
	return nil
}

// Busy reports whether a batch is under way, and nothing can be
// accepted.
func (s *STF) Busy() bool { return s.open }

// Exited is closed once the STF worker has ended.
func (s *STF) Exited() <-chan struct{} { return s.worker.Exited() }

// Close ends the STF worker.
func (s *STF) Close() { s.worker.Close() }

// begin opens the session of batch id at the current root.
func (s *STF) begin(id uint64, submitter types.Address) error {
	s.open = true
	return s.worker.Begin(id, s.root, submitter, s.chain)
}

// apply executes in and returns its record, complete: the STF worker
// has applied it to the session's state.
func (s *STF) apply(in ledger.Input) (applied, error) {
	out, err := s.worker.Input(in, func(assets []codec.AssetID) (ledger.CapRead, error) {
		read, err := s.caps.ProveCaps(s.domainID, in.Ctx.MomentumHeight, in.Ctx.MomentumHash, assets)
		if err != nil {
			err = fmt.Errorf("%w: domain %d at height %d: %w", ledger.ErrCapRead, s.domainID, in.Ctx.MomentumHeight, err)
		}
		return read, err
	})
	if err != nil {
		return applied{}, fmt.Errorf("batch: input %d: %w", in.Ctx.GlobalInputIndex, err)
	}
	if err := checkAnswer(in.Ctx.GlobalInputIndex, s.root, out); err != nil {
		return applied{}, fmt.Errorf("batch: input %d: %w", in.Ctx.GlobalInputIndex, err)
	}

	rec, err := rebuild(out.Record, in.Fee, in.Ctx.RuntimeConfig)
	if err != nil {
		return applied{}, fmt.Errorf("batch: input %d: %w", in.Ctx.GlobalInputIndex, err)
	}
	rec.input = in
	rec.caps = out.Caps
	rec.eff.Status = out.Receipt.Status
	rec.eff.GasUsed = out.Receipt.GasUsed
	rec.eff.ContractID = out.Receipt.ContractID
	rec.eff.CodeHash = out.Receipt.CodeHash
	rec.eff.AbortCode = out.Receipt.AbortCode

	// What the bundle and the receipt say about one input has to agree,
	// and with the input: this process builds both from these fields.
	want, err := assembleReceipt(rec, out.Receipt.BatchID, in.Ctx.RuntimeConfig)
	if err != nil {
		return applied{}, fmt.Errorf("batch: input %d: %w", in.Ctx.GlobalInputIndex, err)
	}
	if want != out.Receipt {
		return applied{}, fmt.Errorf("batch: input %d: the STF worker's receipt differs from the one its result gives", in.Ctx.GlobalInputIndex)
	}

	s.held[in.Ctx.GlobalInputIndex] = heldInput{in: in, before: s.chain}
	s.root = rec.postStateRoot
	s.chain = codec.NextInputChainValue(s.chain, in.Record())
	return rec, nil
}

// checkAnswer checks what the STF worker says about an input that starts
// from root, as far as this process can without the state. It cannot
// derive the root after the input. A wrong one shows at the next input
// that reads something, since the proofs have to hold for it.
func checkAnswer(index uint64, root types.Hash, out stfworker.Applied) error {
	r := out.Result
	switch {
	case r.GlobalInputIndex != index:
		return fmt.Errorf("the STF worker's result is for input %d", r.GlobalInputIndex)
	case r.PreStateRoot != root:
		return fmt.Errorf("the STF worker starts from root %s, not %s", r.PreStateRoot, root)
	case out.Receipt.Status != codec.StatusSuccess && r.PostStateRoot != root:
		return fmt.Errorf("the STF worker's root changes with status %d", out.Receipt.Status)
	}
	witnessed := make(map[trie.Path]bool, len(out.Record.Witnesses))
	for _, w := range out.Record.Witnesses {
		witnessed[w.DerivedKey] = true
		var ok bool
		var err error
		switch w.Form {
		case codec.WitnessValue:
			ok, err = trie.VerifyProofByPath(root, w.DerivedKey, w.Value, w.Proof)
		case codec.WitnessAbsent:
			ok, err = trie.VerifyAbsenceByPath(root, w.DerivedKey, w.Proof)
		default:
			continue // it has only the value's length and hash
		}
		if err != nil || !ok {
			return fmt.Errorf("the STF worker's proof of key %x does not hold for root %s: %v", w.DerivedKey, root, err)
		}
	}
	for _, e := range r.StateDiff {
		if !witnessed[e.Key] {
			return fmt.Errorf("the STF worker has no witness for key %x, which the input writes", e.Key)
		}
	}
	return nil
}

// end ends the session with the last of records and checks what the STF
// worker says about the batch against b, which this process assembled.
func (s *STF) end(records []applied, b codec.BatchCommitment) error {
	s.open = false
	last := records[len(records)-1]
	got, err := s.worker.End(b.LastInputSeq)
	if err != nil {
		return fmt.Errorf("batch %d: %w", b.BatchID, err)
	}
	// The input carried into the next batch, if there is one, is undone.
	chain := s.held[b.LastInputSeq].before
	chain = codec.NextInputChainValue(chain, last.input.Record())
	s.root, s.chain = got.PostStateRoot, chain

	flow, err := got.AssetFlow.Encode()
	if err != nil {
		return fmt.Errorf("batch %d: %w", b.BatchID, err)
	}
	wantFlow, err := b.AssetFlowSummary.Encode()
	if err != nil {
		return fmt.Errorf("batch %d: %w", b.BatchID, err)
	}
	switch {
	case got.PostStateRoot != b.PostStateRoot:
		return fmt.Errorf("batch %d: the STF worker's root is %s, not %s", b.BatchID, got.PostStateRoot, b.PostStateRoot)
	case got.ReceiptRoot != b.ReceiptRoot:
		return fmt.Errorf("batch %d: the STF worker's receiptRoot is %s, not %s", b.BatchID, got.ReceiptRoot, b.ReceiptRoot)
	case got.OutboxRoot != b.OutboxRoot:
		return fmt.Errorf("batch %d: the STF worker's outboxRoot is %s, not %s", b.BatchID, got.OutboxRoot, b.OutboxRoot)
	case !bytes.Equal(flow, wantFlow):
		return fmt.Errorf("batch %d: the STF worker's assetFlowSummary differs", b.BatchID)
	case got.FeeTotal != b.FeeTotal:
		return fmt.Errorf("batch %d: the STF worker's feeTotal differs", b.BatchID)
	case got.InputChain != chain:
		return fmt.Errorf("batch %d: the STF worker's input chain value is %s, not %s", b.BatchID, got.InputChain, chain)
	}
	return nil
}

// again applies the held inputs records names, from the root the first
// of them starts from, in a session of batch id. It calls progress, when
// it is set, after each.
func (s *STF) again(id uint64, submitter types.Address, records []Record, progress func(uint64)) ([]applied, error) {
	first, ok := s.held[records[0].Index()]
	if !ok {
		return nil, fmt.Errorf("batch %d: input %d is not held", id, records[0].Index())
	}
	s.root, s.chain = records[0].a.preStateRoot, first.before
	if err := s.begin(id, submitter); err != nil {
		return nil, err
	}
	out := make([]applied, len(records))
	for i, r := range records {
		h, ok := s.held[r.Index()]
		if !ok {
			return nil, fmt.Errorf("batch %d: input %d is not held", id, r.Index())
		}
		rec, err := s.apply(h.in)
		if err != nil {
			return nil, err
		}
		if !bytes.Equal(rec.encodedResult, r.a.encodedResult) {
			return nil, fmt.Errorf("batch %d: input %d has another result than before", id, r.Index())
		}
		out[i] = rec
		if progress != nil {
			progress(r.Index())
		}
	}
	return out, nil
}

// computeSTF is computeRecord in the STF worker. It opens the batch's
// session with its first input.
func (d *Driver) computeSTF(in ledger.Input) (applied, error) {
	s := d.cfg.STF
	if !s.open {
		if err := s.begin(d.batchID, d.cfg.ExecutorID); err != nil {
			return applied{}, fmt.Errorf("batch: %w", err)
		}
	}
	rec, err := s.apply(in)
	if err != nil {
		return applied{}, err
	}

	var args codec.InputArgs
	if ci, err := codec.DecodeInput(rec.inputData, in.Ctx.RuntimeConfig); err == nil {
		args = ci.Args
	} else if !errors.Is(err, codec.ErrInvalidKind) {
		return applied{}, fmt.Errorf("batch: decode canonical input: %w", err)
	}
	if err := CheckEffects(rec.eff, domain.InputContext{GlobalInputIndex: in.Ctx.GlobalInputIndex, L1Sender: in.Ctx.L1Sender}, args); err != nil {
		return applied{}, err
	}
	for _, m := range rec.eff.OutboxMessages {
		if asset, _, capped, ok := debitOf(m); ok && capped {
			if _, asked := rec.caps[asset]; !asked {
				return applied{}, fmt.Errorf("batch: input %d debits asset %x and the STF worker did not read its cap", in.Ctx.GlobalInputIndex, asset)
			}
		}
	}

	br := codec.BundleInputRecord{GlobalInputIndex: in.Ctx.GlobalInputIndex, InputData: rec.inputData, Witnesses: rec.witnesses}
	if codec.HasChunkData(rec.inputData) {
		br.ChunkData = in.Ctx.SourceData
	}
	rec.checkBytes = checkBytes(br, in.Ctx.RuntimeConfig)
	return rec, nil
}
