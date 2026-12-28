package batch

import (
	"bytes"
	"crypto/sha3"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/zenon-network/go-zenon/common/trie"
	"github.com/zenon-network/go-zenon/common/types"

	"github.com/Zeno-L2/zeno-executor/domain"
	"github.com/Zeno-L2/zeno-executor/internal/codec"
	"github.com/Zeno-L2/zeno-executor/internal/ledger"
	"github.com/Zeno-L2/zeno-executor/internal/stfworker"
)

// TestCheckAnswer gives checkAnswer the answer to an input that reads one
// key, writes another and only notes that a third one is there, and then the same one
// with one thing wrong.
func TestCheckAnswer(t *testing.T) {
	paths := []trie.Path{{1}, {2}, {3}}
	values := [][]byte{{10}, {20}, {30}}
	root, err := trie.RootOfLeaves(paths, values)
	if err != nil {
		t.Fatal(err)
	}
	prove := func(p trie.Path) codec.WitnessEntry {
		present, value, proof, err := trie.ProveByPath(paths, values, p)
		if err != nil {
			t.Fatal(err)
		}
		if !present {
			return codec.WitnessEntry{DerivedKey: p, Form: codec.WitnessAbsent, Proof: proof}
		}
		return codec.WitnessEntry{DerivedKey: p, Form: codec.WitnessValue, Value: value, Proof: proof}
	}
	length := func(p trie.Path) codec.WitnessEntry {
		w := prove(p)
		w.Form, w.ValueLen, w.ValueHash, w.Value = codec.WitnessLengthAndHash, uint32(len(w.Value)), types.Hash(sha3.Sum256(w.Value)), nil
		return w
	}
	after, err := trie.RootOfLeaves([]trie.Path{{1}, {2}, {3}, {4}}, [][]byte{{10}, {20}, {30}, {40}})
	if err != nil {
		t.Fatal(err)
	}
	answer := func() stfworker.Applied {
		return stfworker.Applied{
			Record: codec.BundleInputRecord{GlobalInputIndex: 7, Witnesses: []codec.WitnessEntry{prove(paths[0]), prove(trie.Path{4}), length(paths[2])}},
			Result: codec.ExecutionResult{
				GlobalInputIndex: 7, PreStateRoot: root, PostStateRoot: after,
				StateDiff: []codec.StateDiffEntry{{Key: trie.Path{4}, Value: []byte{40}}},
			},
			Receipt: codec.Receipt{Status: codec.StatusSuccess},
		}
	}
	for _, tc := range []struct {
		name   string
		change func(*stfworker.Applied)
		want   string // part of the error, empty for none
	}{
		{"right", func(*stfworker.Applied) {}, ""},
		{"failed without a change", func(a *stfworker.Applied) {
			a.Receipt.Status, a.Result.PostStateRoot, a.Result.StateDiff = codec.StatusRevert, root, nil
		}, ""},
		{"another input", func(a *stfworker.Applied) { a.Result.GlobalInputIndex = 8 }, "for input 8"},
		{"another root before", func(a *stfworker.Applied) { a.Result.PreStateRoot = after }, "starts from root"},
		{"failed with a change", func(a *stfworker.Applied) { a.Receipt.Status = codec.StatusRevert }, "changes with status"},
		{"another value read", func(a *stfworker.Applied) { a.Record.Witnesses[0].Value = []byte{11} }, "do not hold"},
		{"a key said to be absent", func(a *stfworker.Applied) {
			w := &a.Record.Witnesses[0]
			w.Form, w.Value = codec.WitnessAbsent, nil
		}, "do not hold"},
		{"a proof of another key", func(a *stfworker.Applied) { a.Record.Witnesses[1].DerivedKey = paths[1] }, "do not hold"},
		{"a damaged proof", func(a *stfworker.Applied) {
			p := a.Record.Witnesses[0].Proof
			p[len(p)-1] ^= 1
		}, "do not hold"},
		{"another length", func(a *stfworker.Applied) { a.Record.Witnesses[2].ValueLen++ }, "do not hold"},
		{"another hash", func(a *stfworker.Applied) { a.Record.Witnesses[2].ValueHash[5] ^= 1 }, "do not hold"},
		{"a length at another key", func(a *stfworker.Applied) { a.Record.Witnesses[2].DerivedKey = paths[0] }, "do not hold"},
		{"a length of a key that is absent", func(a *stfworker.Applied) { a.Record.Witnesses[2].Proof = prove(trie.Path{4}).Proof }, "do not hold"},
		{"a damaged proof of a length", func(a *stfworker.Applied) {
			p := a.Record.Witnesses[2].Proof
			p[len(p)-1] ^= 1
		}, "do not hold"},
		{"a proof of a length cut short", func(a *stfworker.Applied) {
			a.Record.Witnesses[2].Proof = a.Record.Witnesses[2].Proof[:20]
		}, "do not hold"},
		{"no proof", func(a *stfworker.Applied) { a.Record.Witnesses[0].Proof = nil }, "do not hold"},
		{"another root after", func(a *stfworker.Applied) { a.Result.PostStateRoot[31] ^= 1 }, "its state diff leads to"},
		{"the root before as the one after", func(a *stfworker.Applied) { a.Result.PostStateRoot = root }, "its state diff leads to"},
		{"another value written", func(a *stfworker.Applied) { a.Result.StateDiff[0].Value = []byte{41} }, "its state diff leads to"},
		{"a write left out", func(a *stfworker.Applied) { a.Result.StateDiff = nil }, "its state diff leads to"},
		{"a write too many", func(a *stfworker.Applied) {
			a.Result.StateDiff = append(a.Result.StateDiff, codec.StateDiffEntry{Key: paths[2]})
		}, "its state diff leads to"},
		{"a write without a witness", func(a *stfworker.Applied) { a.Record.Witnesses = a.Record.Witnesses[:1] }, "no witness for key"},
	} {
		a := answer()
		tc.change(&a)
		err := checkAnswer(7, root, a)
		if (err == nil) != (tc.want == "") || err != nil && !strings.Contains(err.Error(), tc.want) {
			t.Errorf("%s: checkAnswer = %v, want %q", tc.name, err, tc.want)
		}
	}
}

// TestStoredInputs reads back what WriteInputs wrote, from two files, with
// every field an input can have.
func TestStoredInputs(t *testing.T) {
	read := ledger.CapRead{Caps: []ledger.CapProof{{Value: bytes.Repeat([]byte{7}, 32), Proof: []byte{1, 2}}, {Proof: []byte{3}}}}
	read.Header.Version, read.Header.Height, read.Header.StateRoot = 3, 9, types.Hash{0x51}
	assets := []codec.AssetID{{1}, {2}}
	s := &STF{held: map[uint64]heldInput{}}
	var want []ledger.Input
	for i := range uint64(5) {
		in := ledger.Input{Payload: []byte{byte(i), 0xFF}, Fee: codec.U256{31: byte(i)}}
		in.Ctx = domain.InputContext{
			GlobalInputIndex: 3 * i, MomentumHeight: 7 + i, MomentumTime: 70, MomentumHash: types.Hash{byte(i)}, L1Sender: types.Address{1},
			InputKind: 2, MomentumInputOrdinal: 4, UsedPlasma: 21000, RuntimeConfig: codec.Phase1RuntimeConfig(),
		}
		if i == 1 {
			in.Ctx.SourceData = []byte{}
		} else if i == 2 {
			in.Ctx.SourceData = []byte{5}
		}
		held := heldInput{in: in}
		if i == 3 {
			held.assets, held.read = assets, read
		}
		s.held[3*i] = held
		if i < 4 {
			want = append(want, in)
		}
	}
	dir := t.TempDir()
	files := []string{filepath.Join(dir, "a"), filepath.Join(dir, "b")}
	for i, to := range [][2]uint64{{0, 3}, {4, 11}} {
		var b bytes.Buffer
		if err := s.WriteInputs(&b, to[0], to[1]); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(files[i], b.Bytes(), 0o600); err != nil {
			t.Fatal(err)
		}
	}

	next := &STF{held: map[uint64]heldInput{}}
	src := next.StoredInputs(files)
	for _, w := range want {
		in, ok, err := src.Next()
		if err != nil || !ok || !reflect.DeepEqual(in, w) {
			t.Fatalf("Next = %+v, %v, %v, want %+v", in, ok, err, w)
		}
	}
	if in, ok, err := src.Next(); ok || err != nil {
		t.Fatalf("Next at the end = %+v, %v, %v", in, ok, err)
	}
	if h := next.held[9]; len(next.held) != 1 || !reflect.DeepEqual(h.assets, assets) || !bytes.Equal(h.read.Encode(), read.Encode()) {
		t.Fatalf("held = %+v, want the caps of input 9", next.held)
	}

	if _, _, err := next.StoredInputs([]string{filepath.Join(dir, "c")}).Next(); !errors.Is(err, ErrStore) {
		t.Fatalf("a file that is not there: %v, want ErrStore", err)
	}
	if err := os.WriteFile(files[0], []byte(`{"input":{"Payload":"AA`), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, _, err := next.StoredInputs(files).Next(); err == nil || errors.Is(err, ErrStore) {
		t.Fatalf("a file cut short: %v, want a fault", err)
	}
}
