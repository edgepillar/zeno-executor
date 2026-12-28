package batch

import (
	"bytes"
	"crypto/sha3"
	"math/rand/v2"
	"slices"
	"testing"

	"github.com/zenon-network/go-zenon/common/trie"
	"github.com/zenon-network/go-zenon/common/types"

	"github.com/Zeno-L2/zeno-executor/internal/codec"
)

// provenState is a random state. Its paths share long beginnings, down to
// the last bit, so that a walk passes many levels and a deletion often
// moves a branch no proof opened.
type provenState struct {
	rnd    *rand.Rand
	tree   *trie.CompactTree
	values map[trie.Path][]byte
}

func newProvenState(seed uint64, leaves int) *provenState {
	s := &provenState{rnd: rand.New(rand.NewPCG(seed, 1)), tree: trie.NewCompactTree(), values: map[trie.Path][]byte{}}
	for range leaves {
		s.write(s.path(), s.value())
	}
	return s
}

func (s *provenState) path() (p trie.Path) {
	for _, at := range []int{0, 1, 15, 31} {
		p[at] = byte(s.rnd.IntN(4)) << (s.rnd.IntN(2) * 6)
	}
	return p
}

func (s *provenState) value() []byte {
	return bytes.Repeat([]byte{byte(s.rnd.Uint32())}, s.rnd.IntN(3))
}

func (s *provenState) write(p trie.Path, value []byte) {
	if value == nil {
		s.tree.Delete(p)
		delete(s.values, p)
	} else {
		s.tree.Insert(p, value)
		s.values[p] = value
	}
}

// witness proves what p has, in a form drawn at random.
func (s *provenState) witness(p trie.Path) codec.WitnessEntry {
	present, value, proof := s.tree.ProveByPath(p)
	w := codec.WitnessEntry{DerivedKey: p, Form: codec.WitnessAbsent, Proof: proof}
	switch {
	case present && s.rnd.IntN(2) == 0:
		w.Form, w.Value = codec.WitnessValue, value
	case present:
		w.Form, w.ValueLen, w.ValueHash = codec.WitnessLengthAndHash, uint32(len(value)), sha3.Sum256(value)
	}
	return w
}

// touch returns up to n witnesses of different keys. Every second one is for
// a key the state has.
func (s *provenState) touch(n int) (witnesses []codec.WitnessEntry) {
	seen := map[trie.Path]bool{}
	for range n {
		p := s.path()
		if s.rnd.IntN(2) == 0 {
			for q := range s.values {
				if bytes.Compare(q[:], p[:]) >= 0 {
					p = q
					break
				}
			}
		}
		if !seen[p] {
			seen[p] = true
			witnesses = append(witnesses, s.witness(p))
		}
	}
	return witnesses
}

// TestProvenTree writes to random keys of random states, and wants the root
// the whole state has after that.
func TestProvenTree(t *testing.T) {
	for seed := range uint64(4000) {
		s := newProvenState(seed, int(seed%40))
		witnesses := s.touch(1 + s.rnd.IntN(12))
		tree, err := openTree(s.tree.Root(), witnesses)
		if err != nil {
			t.Fatalf("seed %d: openTree: %v", seed, err)
		}
		if got := tree.rootHash(); got != s.tree.Root() {
			t.Fatalf("seed %d: root before a write = %s, want %s", seed, got, s.tree.Root())
		}
		// Some keys are only read, and some are written twice.
		for range s.rnd.IntN(2 * len(witnesses)) {
			p := witnesses[s.rnd.IntN(len(witnesses))].DerivedKey
			var value []byte
			if s.rnd.IntN(2) == 0 {
				value = s.value()
			}
			s.write(p, value)
			if err := tree.write(p, value); err != nil {
				t.Fatalf("seed %d: write: %v", seed, err)
			}
			if s.rnd.IntN(4) == 0 {
				tree.rootHash() // must not keep a later write from the root
			}
		}
		if got := tree.rootHash(); got != s.tree.Root() {
			t.Fatalf("seed %d: root = %s, want %s", seed, got, s.tree.Root())
		}
	}
}

// TestProvenTreeRefuses changes one of some proofs, or what it is said to
// prove, and wants openTree to take exactly what package trie takes.
func TestProvenTreeRefuses(t *testing.T) {
	refused := 0
	for seed := range uint64(20000) {
		s := newProvenState(seed, int(seed%12))
		witnesses := s.touch(1 + s.rnd.IntN(4))
		root := s.tree.Root()
		values := make([][]byte, len(witnesses))
		for i, w := range witnesses {
			values[i] = s.values[w.DerivedKey]
		}
		want := true
		w := &witnesses[s.rnd.IntN(len(witnesses))]
		switch s.rnd.IntN(12) {
		case 0:
			w.Proof[s.rnd.IntN(len(w.Proof))] ^= 1 << s.rnd.IntN(8)
		case 1:
			w.Proof = w.Proof[:s.rnd.IntN(len(w.Proof))]
		case 2:
			w.Proof = append(w.Proof, make([]byte, 1+s.rnd.IntN(68))...)
		case 3:
			w.Proof = s.witness(s.path()).Proof
		case 4:
			w.DerivedKey = s.path()
		case 5:
			w.Proof[0] = byte(s.rnd.IntN(4))
		case 6:
			root = types.Hash{}
		case 7:
			if len(w.Proof) >= 65 {
				clear(w.Proof[33:65])
			}
		case 8:
			switch w.Form {
			case codec.WitnessValue:
				w.Value = append(bytes.Clone(w.Value), 1)
			case codec.WitnessLengthAndHash:
				w.ValueLen ^= uint32(s.rnd.IntN(2))
				w.ValueHash[s.rnd.IntN(32)] ^= 1
			}
			want = w.Form == codec.WitnessAbsent
		case 9: // the walk passes another level
			if level := s.rnd.IntN(256); len(w.Proof) >= 65 {
				last := 0
				for i := range 256 {
					if w.Proof[1+i/8]&(0x80>>(i%8)) != 0 {
						last = i
					}
				}
				w.Proof[1+last/8] ^= 0x80 >> (last % 8)
				w.Proof[1+level/8] |= 0x80 >> (level % 8)
			}
		case 10: // the walk goes on below its leaf
			level := 224 + s.rnd.IntN(32)
			if at := &w.Proof[1+level/8]; *at&(0x80>>(level%8)) == 0 {
				*at |= 0x80 >> (level % 8)
				w.Proof = slices.Insert(w.Proof, 33, bytes.Repeat([]byte{1}, 32)...)
			}
		case 11:
			w.Proof = make([]byte, 33)
		}
		for i, w := range witnesses {
			ok := false
			if w.Form == codec.WitnessAbsent {
				ok, _ = trie.VerifyAbsenceByPath(root, w.DerivedKey, w.Proof)
			} else {
				ok, _ = trie.VerifyProofByPath(root, w.DerivedKey, values[i], w.Proof)
			}
			want = want && ok
		}
		if !want {
			refused++
		}
		if _, err := openTree(root, witnesses); (err == nil) != want {
			t.Fatalf("seed %d: openTree = %v, and package trie takes the proofs: %v", seed, err, want)
		}
	}
	if refused < 10000 {
		t.Fatalf("only %d of the changes were wrong", refused)
	}
}

// TestProvenTreeWithoutProof writes to keys no proof is about.
func TestProvenTreeWithoutProof(t *testing.T) {
	s := newProvenState(1, 0)
	for i := range byte(8) {
		s.write(trie.Path{i << 5}, []byte{i})
	}
	for _, witnesses := range [][]codec.WitnessEntry{nil, {s.witness(trie.Path{})}} {
		for _, value := range [][]byte{nil, {1}} {
			tree, err := openTree(s.tree.Root(), witnesses)
			if err != nil {
				t.Fatal(err)
			}
			if err := tree.write(trie.Path{7 << 5}, value); err != errClosed {
				t.Errorf("write %v with %d proofs = %v, want %v", value, len(witnesses), err, errClosed)
			}
		}
	}
}
