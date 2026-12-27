package ledger

import (
	"encoding/binary"
	"errors"
	"fmt"

	"github.com/zenon-network/go-zenon/chain/nom"
	"github.com/zenon-network/go-zenon/common/types"

	"github.com/Zeno-L2/zeno-executor/internal/codec"
)

// CapRead is one momentum's withdrawal caps with what proves them: the
// momentum's header, whose hash an input's record carries, and each
// cap with its proof against the state root in that header.
type CapRead struct {
	Header nom.SignedMomentumHeader // PublicKey and Signature are not used
	Caps   []CapProof
}

// CapProof is the stored MaxBatchWithdrawal of one asset, 32 bytes, or
// a nil Value for an asset with no AssetConfig, with the smt-v2 proof
// of either.
type CapProof struct {
	Value []byte
	Proof []byte
}

// CapProver returns the caps of assets, in that order, at the momentum
// (height, hash) with their proofs. Its errors are those of CapSource.
//
// The momentum is the one an input's record names, which holds the
// input's send (SPEC §21.9). CapSource, which the Go STF reads, takes
// the momentum that confirmed the receive.
type CapProver interface {
	ProveCaps(domainID uint32, height uint64, hash types.Hash, assets []codec.AssetID) (CapRead, error)
}

const (
	capHeaderLen = 6*8 + 6*32
	maxCapProof  = 16 << 10 // an smt-v2 proof has at most 8,293 bytes
)

// Encode returns the payload of an L1Read frame of the STF worker: the
// header's hashed fields, then per asset a presence byte, the value
// when it is 1, and the length-prefixed proof.
func (r CapRead) Encode() []byte {
	h := &r.Header
	out := make([]byte, 0, capHeaderLen+len(r.Caps)*(1+32+4+1024))
	for _, v := range []uint64{h.Version, h.ChainIdentifier} {
		out = binary.BigEndian.AppendUint64(out, v)
	}
	out = append(out, h.PreviousHash[:]...)
	for _, v := range []uint64{h.Height, h.TimestampUnix} {
		out = binary.BigEndian.AppendUint64(out, v)
	}
	for _, v := range []types.Hash{h.DataHash, h.ContentHash, h.ChangesHash} {
		out = append(out, v[:]...)
	}
	for _, v := range []uint64{h.NextFusionPrice, h.NextWorkPrice} {
		out = binary.BigEndian.AppendUint64(out, v)
	}
	out = append(append(out, h.StateRoot[:]...), h.NextScheduleHash[:]...)
	for _, c := range r.Caps {
		if c.Value == nil {
			out = append(out, 0)
		} else {
			out = append(append(out, 1), c.Value...)
		}
		out = binary.BigEndian.AppendUint32(out, uint32(len(c.Proof)))
		out = append(out, c.Proof...)
	}
	return out
}

var errCapRead = errors.New("ledger: malformed cap read")

// DecodeCapRead decodes what Encode wrote for count assets.
func DecodeCapRead(b []byte, count int) (CapRead, error) {
	var r CapRead
	take := func(n int) []byte {
		if n > len(b) {
			b = nil
			return nil
		}
		out := b[:n]
		b = b[n:]
		return out
	}
	if len(b) < capHeaderLen {
		return CapRead{}, errCapRead
	}
	h := &r.Header
	u64 := func() uint64 { return binary.BigEndian.Uint64(take(8)) }
	hash := func() (out types.Hash) { copy(out[:], take(32)); return out }
	h.Version, h.ChainIdentifier = u64(), u64()
	h.PreviousHash = hash()
	h.Height, h.TimestampUnix = u64(), u64()
	h.DataHash, h.ContentHash, h.ChangesHash = hash(), hash(), hash()
	h.NextFusionPrice, h.NextWorkPrice = u64(), u64()
	h.StateRoot, h.NextScheduleHash = hash(), hash()
	for range count {
		var c CapProof
		switch present := take(1); {
		case present == nil || present[0] > 1:
			return CapRead{}, errCapRead
		case present[0] == 1:
			if c.Value = take(32); c.Value == nil {
				return CapRead{}, errCapRead
			}
		}
		size := take(4)
		if size == nil {
			return CapRead{}, errCapRead
		}
		n := binary.BigEndian.Uint32(size)
		if n > maxCapProof || int(n) > len(b) {
			return CapRead{}, errCapRead
		}
		c.Proof = take(int(n))
		r.Caps = append(r.Caps, c)
	}
	if len(b) != 0 {
		return CapRead{}, errCapRead
	}
	return r, nil
}

// Amounts returns the cap of each asset, zero for one with no
// AssetConfig.
func (r CapRead) Amounts() ([]codec.U256, error) {
	out := make([]codec.U256, len(r.Caps))
	for i, c := range r.Caps {
		if c.Value != nil && len(c.Value) != len(out[i]) {
			return nil, fmt.Errorf("%w: a cap of %d bytes", errCapRead, len(c.Value))
		}
		copy(out[i][:], c.Value)
	}
	return out, nil
}

// Record returns the InputRecord Settlement folds into the domain's
// input chain for in.
func (in Input) Record() codec.InputRecord {
	return codec.InputRecord{
		InputEncoding:        in.Payload,
		GlobalInputIndex:     in.Ctx.GlobalInputIndex,
		MomentumInputOrdinal: in.Ctx.MomentumInputOrdinal,
		MomentumHeight:       in.Ctx.MomentumHeight,
		MomentumTime:         in.Ctx.MomentumTime,
		MomentumHash:         in.Ctx.MomentumHash,
		L1Sender:             in.Ctx.L1Sender,
		UsedPlasma:           in.Ctx.UsedPlasma,
		Fee:                  in.Fee,
		RuntimeConfigHash:    types.NewHash(in.Ctx.RuntimeConfig.Encode()),
	}
}
