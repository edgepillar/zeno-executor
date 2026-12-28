package settlement

import (
	"errors"
	"fmt"

	"github.com/zenon-network/go-zenon/chain/nom"
	"github.com/zenon-network/go-zenon/common/types"
	"github.com/zenon-network/go-zenon/vm/embedded/definition"

	"github.com/Zeno-L2/zeno-executor/internal/codec"
	"github.com/Zeno-L2/zeno-executor/internal/ledger"
	"github.com/Zeno-L2/zeno-executor/internal/recovery"
)

// MaxBatchWithdrawal proves the domain's AssetConfig for asset against the state root of the
// momentum at height, which must hash to hash. supervisor.CapCache caches its answers per asset.
func (r *Reader) MaxBatchWithdrawal(domainID uint32, height uint64, hash types.Hash, asset codec.AssetID) (codec.U256, error) {
	m, err := r.capMomentum(height, hash)
	if err != nil {
		return codec.U256{}, err
	}
	// Build the view from this momentum: a second fetch could return a different momentum.
	v := &View{Height: height, c: r.c, root: m.StateRoot, time: m.TimestampUnix}

	cfg, ok, err := v.AssetConfig(domainID, types.Hash(asset))
	if err != nil {
		if errors.Is(err, recovery.ErrHalted) {
			if uerr := r.unchanged(height, hash); uerr != nil {
				return codec.U256{}, uerr
			}
		}
		return codec.U256{}, err
	}
	if !ok {
		return codec.U256{}, nil
	}
	amount, err := codec.U256FromBig(cfg.MaxBatchWithdrawal)
	if err != nil {
		return codec.U256{}, halted(height, "domain %d asset %x MaxBatchWithdrawal does not fit 256 bits", domainID, asset)
	}
	return amount, nil
}

// capMomentum returns the momentum at height, which must hash to hash
// and carry a state root.
func (r *Reader) capMomentum(height uint64, hash types.Hash) (*nom.Momentum, error) {
	ms, err := r.c.DetailedMomentumsByHeight(height, 1)
	if err != nil {
		return nil, err
	}
	m, err := checkedMomentum(ms, height)
	if err != nil {
		return nil, err
	}
	if m.Hash != hash {
		return nil, fmt.Errorf("settlement: node's momentum at height %d is %s, not %s", height, m.Hash, hash)
	}
	if m.Version < nom.StateRootMomentumVersion {
		return nil, fmt.Errorf("settlement: StateRootSpork is not active at height %d (momentum version %d)", height, m.Version)
	}
	return m, nil
}

// ProveCaps implements ledger.CapProver: it returns the header of the
// momentum at height, which must hash to hash, and the domain's stored
// MaxBatchWithdrawal for each asset with its proof against the state
// root in it. It has verified every proof, so an STF worker that
// refuses one was not given what the node answered.
func (r *Reader) ProveCaps(domainID uint32, height uint64, hash types.Hash, assets []codec.AssetID) (ledger.CapRead, error) {
	m, err := r.capMomentum(height, hash)
	if err != nil {
		return ledger.CapRead{}, err
	}
	v := &View{Height: height, c: r.c, root: m.StateRoot, time: m.TimestampUnix, hash: m.Hash}
	out := ledger.CapRead{Header: *m.SignedHeader()}
	for _, asset := range assets {
		p, err := v.proveAt(types.SettlementContract, definition.AssetConfigKey(domainID, types.Hash(asset)))
		if err != nil {
			return ledger.CapRead{}, err
		}
		c := ledger.CapProof{Proof: p.Proof}
		if len(p.Value) != 0 {
			if len(p.Value) != 32 {
				return ledger.CapRead{}, halted(height, "domain %d asset %x has a stored AssetConfig of %d bytes", domainID, asset, len(p.Value))
			}
			c.Value = p.Value
		}
		out.Caps = append(out.Caps, c)
	}
	return out, nil
}

// AcceptedAt returns the domain's nextBatchId, proven in the state of the
// momentum at height, which must hash to hash: how many batches Settlement
// had accepted by there.
func (r *Reader) AcceptedAt(domainID uint32, height uint64, hash types.Hash) (uint64, error) {
	m, err := r.capMomentum(height, hash)
	if err != nil {
		return 0, err
	}
	v := &View{Height: height, c: r.c, root: m.StateRoot, time: m.TimestampUnix, hash: m.Hash}
	cur, err := v.InputSequenceCursor(domainID)
	if err != nil {
		return 0, err
	}
	return cur.NextBatchId, nil
}
