package batch

import (
	"bytes"
	"crypto/sha3"
	"encoding/binary"
	"errors"
	"fmt"
	"maps"
	"math"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/zenon-network/go-zenon/common/crypto"
	"github.com/zenon-network/go-zenon/common/trie"
	"github.com/zenon-network/go-zenon/common/types"

	"github.com/Zeno-L2/zeno-executor/domain"
	"github.com/Zeno-L2/zeno-executor/internal/codec"
	"github.com/Zeno-L2/zeno-executor/internal/ledger"
	"github.com/Zeno-L2/zeno-executor/internal/stfworker"
	"github.com/Zeno-L2/zeno-executor/plugins/wasm"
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

// scripted is an STF over a program that says Hello and then frames, whatever
// it is asked. A frame is its kind and its payload.
func scripted(t *testing.T, caps ledger.CapProver, frames ...[]byte) *STF {
	t.Helper()
	var said []byte
	for _, f := range append([][]byte{append([]byte{0x81, 0, 0, 0, 0}, make([]byte, 64)...)}, frames...) {
		said = append(binary.BigEndian.AppendUint32(said, uint32(len(f))), f...)
	}
	dir := t.TempDir()
	words, program := filepath.Join(dir, "words"), filepath.Join(dir, "program")
	script := "#!/bin/sh\n/bin/cat '" + words + "' >&3\nexec /bin/cat <&3 >/dev/null\n"
	if err := errors.Join(os.WriteFile(words, said, 0o600), os.WriteFile(program, []byte(script), 0o755)); err != nil {
		t.Fatal(err)
	}
	w, err := stfworker.Start(stfworker.Config{Binary: program, DomainID: 1, NetworkName: "testnet", Directory: dir})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(w.Close)
	s, err := NewSTF(w, 1, caps)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

// provers is a ledger.CapProver that notes what it is asked for.
type provers struct {
	asked [][]codec.AssetID
	err   error
}

func (p *provers) ProveCaps(_ uint32, _ uint64, _ types.Hash, assets []codec.AssetID) (ledger.CapRead, error) {
	p.asked = append(p.asked, assets)
	return ledger.CapRead{Caps: make([]ledger.CapProof, len(assets))}, p.err
}

// TestAcceptForgetsInputs drops the inputs up to an accepted root, once the
// STF worker has said that it is durable.
func TestAcceptForgetsInputs(t *testing.T) {
	root := types.Hash{0x51}
	halted := []byte{0x8A, 3, 0, 0, 0, 0}
	s := scripted(t, &provers{}, append([]byte{0x87}, root[:]...), halted)
	s.held = map[uint64]heldInput{1: {}, 4: {}, 5: {}, 9: {}}
	held := func() []uint64 { return slices.Sorted(maps.Keys(s.held)) }
	s.open = true
	if err := s.Accept(root, 4); err == nil || len(s.held) != 4 {
		t.Fatalf("Accept with a batch under way = %v, holds %v", err, held())
	}
	s.open = false
	if err := s.Accept(root, 4); err != nil || !slices.Equal(held(), []uint64{5, 9}) {
		t.Fatalf("Accept = %v, holds %v, want 5 and 9", err, held())
	}
	if err := s.Accept(types.Hash{0x52}, 9); !errors.Is(err, stfworker.ErrFault) || !slices.Equal(held(), []uint64{5, 9}) {
		t.Fatalf("Accept that fails = %v, holds %v", err, held())
	}
	if _, err := NewSTF(nil, 1, &provers{}); err == nil {
		t.Error("an STF without an STF worker")
	}
	if _, err := NewSTF(&stfworker.Worker{}, 1, nil); err == nil {
		t.Error("an STF without a source of caps")
	}
}

// TestCapsOfAHeldInput answers the STF worker with the caps of the first
// time, but only when it asks for the same assets.
func TestCapsOfAHeldInput(t *testing.T) {
	first, other := []codec.AssetID{{1}, {2}}, []codec.AssetID{{1}, {3}}
	in := ledger.Input{Ctx: domain.InputContext{GlobalInputIndex: 7, RuntimeConfig: codec.Phase1RuntimeConfig()}}
	away := errors.New("away")
	for _, tc := range []struct {
		name string
		held []codec.AssetID
		read bool
	}{{"the same", first, false}, {"others", other, true}, {"none", nil, true}} {
		ask := append(append(make([]byte, 33), 0, 2), append(first[0][:], first[1][:]...)...)
		ask[0] = 0x82
		p := &provers{err: away}
		s := scripted(t, p, ask, []byte{0x8A, 3, 0, 0, 0, 0})
		s.held[7] = heldInput{assets: tc.held, read: ledger.CapRead{Caps: make([]ledger.CapProof, 2)}}
		_, err := s.apply(in)
		if errors.Is(err, away) != tc.read || errors.Is(err, ledger.ErrCapRead) != tc.read || len(p.asked) != map[bool]int{true: 1}[tc.read] {
			t.Errorf("%s: apply = %v, asked %d times", tc.name, err, len(p.asked))
		}
	}
}

// fixedCaps proves nothing: every asset has no AssetConfig, which no input
// of TestSTFBatches asks about.
type fixedCaps struct{ t *testing.T }

func (c fixedCaps) ProveCaps(uint32, uint64, types.Hash, []codec.AssetID) (ledger.CapRead, error) {
	c.t.Error("a cap is asked for")
	return ledger.CapRead{}, errors.New("no caps here")
}

// answering is a contract that returns v from every call.
func answering(v int8) []byte {
	return slices.Concat([]byte{0, 'a', 's', 'm', 1, 0, 0, 0},
		[]byte{1, 7, 1, 0x60, 2, 0x7F, 0x7F, 1, 0x7E, 3, 2, 1, 0, 5, 3, 1, 0, 1},
		[]byte{7, 16, 2, 6}, []byte("memory"), []byte{2, 0, 3}, []byte("run"), []byte{0, 0},
		[]byte{10, 6, 1, 4, 0, 0x42, byte(v) & 0x7F, 0x0B})
}

// TestSTFBatches applies the same inputs with the Go STF and with the STF
// worker STF_WORKER names and compares the batches, for every budget of
// check bytes at which a batch is cut elsewhere. It applies them a second
// time as Assemble does.
func TestSTFBatches(t *testing.T) {
	binary := os.Getenv("STF_WORKER")
	if binary == "" {
		t.Skip("STF_WORKER names no STF worker")
	}
	cfg := codec.Phase1RuntimeConfig()
	from := types.Address{7}
	metadata := codec.ContractMetadata{Version: codec.ContractMetadataVersion, UpgradePolicy: codec.PolicyImmutable}.Encode()
	call := func(id types.Hash, payload int) []byte {
		b, err := codec.Input{SourceAccountBlockHash: hashN(1), Args: codec.CallL2Args{TargetContract: id, PlasmaLimit: 5_000_000, Payload: make([]byte, payload)}}.Encode(cfg)
		if err != nil {
			t.Fatal(err)
		}
		return b
	}
	chainID := crypto.Hash([]byte("ZENON_WASM_L2:"), []byte("testnet"))
	contract := func(index uint64) types.Hash {
		return types.BytesToHashPanic(crypto.Hash(from[:], binary64(index), chainID))
	}
	storage, err := codec.Input{SourceAccountBlockHash: hashN(1), Args: codec.BuyStorageArgs{ContractID: contract(0), Bytes: 4000}}.Encode(cfg)
	if err != nil {
		t.Fatal(err)
	}
	deploy := codec.DeployerCall{Op: codec.DeployerDeploy, Metadata: metadata, Bytecode: answering(-5)}
	inputs := []ledger.Input{
		deployerInput(t, hashN(1), 0, from, deploy),
		ledgerInput(1, storage),
		ledgerInput(2, call(contract(0), 100)),
		ledgerInput(3, unsupportedPayload(9, hashN(1))),
		ledgerInput(5, call(hashN(9), 0)), // no contract
		deployerInput(t, hashN(1), 6, from, codec.DeployerCall{Op: codec.DeployerDeploy, Metadata: metadata, Bytecode: answering(0)}),
		ledgerInput(8, call(contract(6), 8000)),
		ledgerInput(9, call(contract(0), 0)),
	}

	// said is every input that OnApplied names.
	drive := func(budget uint64, onSTF bool) (batches []Batch, d *Driver, said *[]uint64) {
		said = new([]uint64)
		c := Config{
			DomainID: 1, ExecutorID: types.Address{9}, Inputs: &fakeInputSource{inputs: slices.Clone(inputs)},
			Bundles: newFakeBundleStore(), Receipts: newFakeReceiptStore(), FirstBatchID: 4,
			OnApplied: func(index uint64) { *said = append(*said, index) },
		}
		if onSTF {
			w, err := stfworker.Start(stfworker.Config{Binary: binary, DomainID: 1, NetworkName: "testnet", Directory: filepath.Join(t.TempDir(), "state")})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(w.Close)
			if c.STF, err = NewSTF(w, 1, fixedCaps{t}); err != nil {
				t.Fatal(err)
			}
		} else {
			plugin, err := wasm.New(wasm.Config{NetworkName: "testnet", CodeStorePath: t.TempDir()})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = plugin.Close() })
			c.Domain, c.Store = plugin, openTestStore(t)
		}
		d, err := New(c)
		if err != nil {
			t.Fatal(err)
		}
		d.maxCheckBytes = budget
		for {
			b, ok, err := d.NextBatch()
			if err != nil {
				t.Fatalf("STF worker %v, budget %d: %v", onSTF, budget, err)
			}
			if !ok {
				return batches, d, said
			}
			batches = append(batches, b)
		}
	}
	same := func(what string, got, want []Batch) {
		t.Helper()
		if len(got) != len(want) {
			t.Fatalf("%s: %d batches, want %d", what, len(got), len(want))
		}
		for i := range want {
			if !reflect.DeepEqual(got[i].Commitment, want[i].Commitment) || !bytes.Equal(got[i].Bundle, want[i].Bundle) || !reflect.DeepEqual(got[i].Receipts, want[i].Receipts) {
				t.Fatalf("%s: batch %d is\n%+v\nwant\n%+v", what, i, got[i].Commitment, want[i].Commitment)
			}
		}
	}

	whole, _, _ := drive(math.MaxUint64, false)
	if len(whole) != 1 {
		t.Fatalf("%d batches without a budget", len(whole))
	}
	var statuses []codec.Status
	for _, r := range whole[0].Receipts {
		statuses = append(statuses, r.Status)
	}
	if r := whole[0].Receipts[2]; r.Status != codec.StatusRevert || r.AbortCode != 5 {
		t.Fatalf("the contract that answers -5 gives %+v", r)
	}
	if want := []codec.Status{
		codec.StatusSuccess, codec.StatusSuccess, codec.StatusRevert, codec.StatusUnsupportedOperation,
		codec.StatusValidationFailed, codec.StatusSuccess, codec.StatusRuntimeFault, codec.StatusRevert,
	}; !slices.Equal(statuses, want) {
		t.Fatalf("statuses %v, want %v", statuses, want)
	}
	// Every sum of neighbours is a budget at which one batch just fits.
	recs, err := codec.DecodeBundle(whole[0].Bundle, cfg)
	if err != nil {
		t.Fatal(err)
	}
	var sizes []uint64
	for _, rec := range recs {
		rec.ExecutionResult = nil
		sizes = append(sizes, checkBytes(rec, cfg))
	}
	budgets := map[uint64]bool{math.MaxUint64: true, 1: true}
	for i := range sizes {
		sum := uint64(0)
		for _, n := range sizes[i:] {
			sum += n
			budgets[sum], budgets[sum-1] = true, true
		}
	}
	cuts := map[string]bool{}
	for budget := range budgets {
		want, _, _ := drive(budget, false)
		got, d, said := drive(budget, true)
		same(fmt.Sprintf("budget %d", budget), got, want)
		ends := ""
		for _, b := range want {
			ends += fmt.Sprint(b.Commitment.LastInputSeq, " ")
		}
		cuts[ends] = true

		// An input that does not fit is applied again in the next batch.
		if len(*said) != len(inputs)+len(want)-1 {
			t.Fatalf("budget %d: %d inputs said to be applied in %d batches", budget, len(*said), len(want))
		}

		// All of it again, as one batch.
		var records []Record
		for i, b := range got {
			r, err := Records(b.Commitment, b.Bundle, d.cfg.Receipts.(*fakeReceiptStore).puts[i].sidecar, b.Fees)
			if err != nil {
				t.Fatal(err)
			}
			records = append(records, r...)
		}
		*said = nil
		b, err := d.Assemble(4, records)
		if err != nil {
			t.Fatalf("budget %d: Assemble: %v", budget, err)
		}
		same("assembled", []Batch{b}, whole)
		if len(*said) != len(inputs) {
			t.Fatalf("budget %d: Assemble says that %d inputs are applied, want %d", budget, len(*said), len(inputs))
		}
	}
	if len(cuts) < 8 {
		t.Fatalf("only %d ways to cut: %v", len(cuts), cuts)
	}
}

func binary64(v uint64) []byte { return binary.BigEndian.AppendUint64(nil, v) }
