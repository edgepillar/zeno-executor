package settlement

import (
	"strings"
	"testing"

	"github.com/zenon-network/go-zenon/common/trie"
	"github.com/zenon-network/go-zenon/common/types"
	"github.com/zenon-network/go-zenon/vm/embedded/definition"

	"github.com/Zeno-L2/zeno-executor/internal/codec"
	"github.com/Zeno-L2/zeno-executor/internal/znnd/znndtest"
)

func wantCap(t *testing.T, fx *znndtest.Fixture) codec.U256 {
	t.Helper()
	want, err := codec.U256FromBig(fx.Expected.AssetConfig.MaxBatchWithdrawal)
	if err != nil {
		t.Fatalf("U256FromBig: %v", err)
	}
	return want
}

func TestMaxBatchWithdrawal(t *testing.T) {
	fx := znndtest.Load(t)
	_, r := newAssignmentReader(t, fx)
	h := fx.ReadHeight
	want := wantCap(t, fx)

	got, err := r.MaxBatchWithdrawal(fx.DomainID, h, hashOf(t, fx, h), codec.AssetID(fx.AssetID))
	if err != nil || got != want {
		t.Fatalf("configured asset = %x, %v; want %x", got, err, want)
	}
	got, err = r.MaxBatchWithdrawal(fx.DomainID, h, hashOf(t, fx, h), codec.AssetID(fx.UnconfiguredAssetID))
	if err != nil || got != (codec.U256{}) {
		t.Fatalf("unconfigured asset = %x, %v; want zero and nil", got, err)
	}
}

func TestMaxBatchWithdrawalNodeFaults(t *testing.T) {
	fx := znndtest.Load(t)
	h := fx.ReadHeight
	asset := codec.AssetID(fx.AssetID)

	t.Run("hash mismatch", func(t *testing.T) {
		_, r := newAssignmentReader(t, fx)
		_, err := r.MaxBatchWithdrawal(fx.DomainID, h, types.Hash{0x01}, asset)
		mustPlain(t, "hash mismatch", err)
	})
	t.Run("node down", func(t *testing.T) {
		srv, r := newAssignmentReader(t, fx)
		srv.SetDown(true)
		_, err := r.MaxBatchWithdrawal(fx.DomainID, h, hashOf(t, fx, h), asset)
		mustPlain(t, "node down", err)
	})
	t.Run("pre-state-root momentum", func(t *testing.T) {
		_, r := newAssignmentReader(t, fx)
		ph := fx.Assignment.PreStateRootEmptyHeight
		_, err := r.MaxBatchWithdrawal(fx.DomainID, ph, hashOf(t, fx, ph), asset)
		mustPlain(t, "pre-state-root momentum", err)
		if !strings.Contains(err.Error(), "StateRootSpork is not active") {
			t.Fatalf("error %q lacks the StateRootSpork text", err)
		}
	})
	t.Run("bad proof at an unchanged momentum", func(t *testing.T) {
		srv, r := newAssignmentReader(t, fx)
		srv.TamperProof(func(p *znndtest.Proof) { p.Root[0] ^= 0x01 })
		_, err := r.MaxBatchWithdrawal(fx.DomainID, h, hashOf(t, fx, h), asset)
		mustHalt(t, "bad proof", err)
	})
}

func TestMaxBatchWithdrawalReorgMidRead(t *testing.T) {
	fx := znndtest.Load(t)
	h := fx.ReadHeight
	hash := hashOf(t, fx, h)

	alt := fx.DetailedMomentum(t, h)
	alt.Momentum.StateRoot = types.Hash{0x03}
	alt.Momentum.Hash = alt.Momentum.ComputeHash()

	srv, r := newAssignmentReader(t, fx)
	srv.TamperProof(func(p *znndtest.Proof) {
		srv.SetMomentum(alt)
		p.Root = alt.Momentum.StateRoot
	})
	_, err := r.MaxBatchWithdrawal(fx.DomainID, h, hash, codec.AssetID(fx.AssetID))
	mustPlain(t, "reorg mid-read", err)
	if !strings.Contains(err.Error(), "changed during the read") {
		t.Fatalf("error %q lacks %q", err, "changed during the read")
	}
}

func TestProveCaps(t *testing.T) {
	fx := znndtest.Load(t)
	h := fx.ReadHeight
	hash := hashOf(t, fx, h)
	assets := []codec.AssetID{codec.AssetID(fx.AssetID), codec.AssetID(fx.UnconfiguredAssetID)}

	_, r := newAssignmentReader(t, fx)
	read, err := r.ProveCaps(fx.DomainID, h, hash, assets)
	if err != nil {
		t.Fatalf("ProveCaps: %v", err)
	}
	if got := read.Header.ComputeHash(); got != hash {
		t.Fatalf("the header hashes to %s, not the momentum's %s", got, hash)
	}
	amounts, err := read.Amounts()
	if err != nil || amounts[0] != wantCap(t, fx) || read.Caps[1].Value != nil {
		t.Fatalf("caps = %x, %v; want %x and an absent one", amounts, err, wantCap(t, fx))
	}
	for i, asset := range assets {
		raw := append(append(append([]byte{0x03}, types.SettlementContract.Bytes()...), 0x04), definition.AssetConfigKey(fx.DomainID, types.Hash(asset))...)
		path, c := trie.Path(types.NewHash(raw)), read.Caps[i]
		var ok bool
		if c.Value != nil {
			ok, err = trie.VerifyProofByPath(read.Header.StateRoot, path, c.Value, c.Proof)
		} else {
			ok, err = trie.VerifyAbsenceByPath(read.Header.StateRoot, path, c.Proof)
		}
		if err != nil || !ok {
			t.Fatalf("the proof of asset %d does not verify against the header: %v", i, err)
		}
	}

	_, err = r.ProveCaps(fx.DomainID, h, types.Hash{0x01}, assets)
	mustPlain(t, "hash mismatch", err)
	srv, r := newAssignmentReader(t, fx)
	srv.TamperProof(func(p *znndtest.Proof) { p.Root[0] ^= 0x01 })
	_, err = r.ProveCaps(fx.DomainID, h, hash, assets)
	mustHalt(t, "bad proof", err)
}

func TestAcceptedAt(t *testing.T) {
	fx := znndtest.Load(t)
	h := fx.ReadHeight
	hash := hashOf(t, fx, h)
	want := fx.Expected.Cursor.NextBatchId
	if want == 0 {
		t.Fatal("the fixture has no accepted batch")
	}
	srv, r := newAssignmentReader(t, fx)
	if next, err := r.AcceptedAt(fx.DomainID, h, hash); err != nil || next != want {
		t.Fatalf("AcceptedAt = %d, %v; want %d", next, err, want)
	}
	_, err := r.AcceptedAt(fx.DomainID, h, types.Hash{0x01})
	mustPlain(t, "hash mismatch", err)
	srv.TamperProof(func(p *znndtest.Proof) { p.Root[0] ^= 0x01 })
	_, err = r.AcceptedAt(fx.DomainID, h, hash)
	mustHalt(t, "bad proof", err)
}
