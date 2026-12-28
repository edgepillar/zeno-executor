package batch

import (
	"strings"
	"testing"

	"github.com/zenon-network/go-zenon/common/trie"
	"github.com/zenon-network/go-zenon/common/types"

	"github.com/Zeno-L2/zeno-executor/internal/codec"
	"github.com/Zeno-L2/zeno-executor/internal/stfworker"
)

// TestCheckAnswer gives checkAnswer the answer to an input that reads one
// key, writes another and leaves a third one alone, and then the same one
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
	after := types.Hash{0xAF}
	answer := func() stfworker.Applied {
		return stfworker.Applied{
			Record: codec.BundleInputRecord{GlobalInputIndex: 7, Witnesses: []codec.WitnessEntry{prove(paths[0]), prove(trie.Path{4})}},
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
		{"another value read", func(a *stfworker.Applied) { a.Record.Witnesses[0].Value = []byte{11} }, "does not hold"},
		{"a key said to be absent", func(a *stfworker.Applied) {
			w := &a.Record.Witnesses[0]
			w.Form, w.Value = codec.WitnessAbsent, nil
		}, "does not hold"},
		{"a proof of another key", func(a *stfworker.Applied) { a.Record.Witnesses[1].DerivedKey = paths[1] }, "does not hold"},
		{"a damaged proof", func(a *stfworker.Applied) {
			p := a.Record.Witnesses[0].Proof
			p[len(p)-1] ^= 1
		}, "does not hold"},
		{"no proof", func(a *stfworker.Applied) { a.Record.Witnesses[0].Proof = nil }, "does not hold"},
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
