package ledger

import (
	"bytes"
	"reflect"
	"testing"

	"github.com/zenon-network/go-zenon/chain/nom"
	"github.com/zenon-network/go-zenon/common/types"

	"github.com/Zeno-L2/zeno-executor/internal/codec"
)

func TestCapReadRoundTrip(t *testing.T) {
	read := CapRead{
		Header: nom.SignedMomentumHeader{
			Version: 3, ChainIdentifier: 69, PreviousHash: types.Hash{1}, Height: 7, TimestampUnix: 1000,
			DataHash: types.Hash{2}, ContentHash: types.Hash{3}, ChangesHash: types.Hash{4},
			NextFusionPrice: 5, NextWorkPrice: 6, StateRoot: types.Hash{7}, NextScheduleHash: types.Hash{8},
		},
		Caps: []CapProof{{Value: bytes.Repeat([]byte{9}, 32), Proof: []byte("proof")}, {Proof: []byte("absent")}},
	}
	b := read.Encode()
	if len(b) != capHeaderLen+(1+32+4+5)+(1+4+6) {
		t.Fatalf("%d bytes", len(b))
	}
	got, err := DecodeCapRead(b, 2)
	if err != nil || !reflect.DeepEqual(got, read) {
		t.Fatalf("DecodeCapRead = %+v, %v, want %+v", got, err, read)
	}
	if got.Header.ComputeHash() != read.Header.ComputeHash() {
		t.Fatal("the header hashes otherwise")
	}
	amounts, err := got.Amounts()
	if err != nil || amounts[0] != codec.U256(bytes.Repeat([]byte{9}, 32)) || amounts[1] != (codec.U256{}) {
		t.Fatalf("Amounts = %v, %v", amounts, err)
	}
	for n := range b {
		if _, err := DecodeCapRead(b[:n], 2); err == nil {
			t.Fatalf("%d of %d bytes decode", n, len(b))
		}
	}
	for _, count := range []int{0, 1, 3} {
		if _, err := DecodeCapRead(b, count); err == nil {
			t.Fatalf("decodes for %d assets", count)
		}
	}
	b[capHeaderLen] = 2
	if _, err := DecodeCapRead(b, 2); err == nil {
		t.Fatal("a presence byte of 2 decodes")
	}
}
