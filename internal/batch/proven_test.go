package batch

import (
	"bytes"
	"crypto/sha3"
	"encoding/binary"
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

// TestProvenTreeRefuses changes some of a few proofs, or what they are said
// to prove, and wants openTree to take exactly what package trie takes.
func TestProvenTreeRefuses(t *testing.T) {
	taken := map[bool]int{}
	for seed := range uint64(40000) {
		s := newProvenState(seed, int(seed%12))
		witnesses := s.touch(1 + s.rnd.IntN(4))
		root := s.tree.Root()
		// A key can come twice. What the state has for each key stays known.
		witnesses = append(witnesses, witnesses[:s.rnd.IntN(2)]...)
		values := make([][]byte, len(witnesses))
		for i, w := range witnesses {
			values[i] = s.values[w.DerivedKey]
			witnesses[i].Proof = bytes.Clone(w.Proof)
		}
		for range 1 + s.rnd.IntN(2) {
			s.damage(&witnesses[s.rnd.IntN(len(witnesses))])
		}
		if s.rnd.IntN(20) == 0 {
			root = types.Hash{}
		}
		want := true
		for i, w := range witnesses {
			ok := false
			switch w.Form {
			case codec.WitnessAbsent:
				ok, _ = trie.VerifyAbsenceByPath(root, w.DerivedKey, w.Proof)
			case codec.WitnessValue:
				ok, _ = trie.VerifyProofByPath(root, w.DerivedKey, w.Value, w.Proof)
			case codec.WitnessLengthAndHash:
				ok, _ = trie.VerifyProofByPath(root, w.DerivedKey, values[i], w.Proof)
				ok = ok && int(w.ValueLen) == len(values[i]) && w.ValueHash == types.Hash(sha3.Sum256(values[i]))
			}
			want = want && ok
		}
		taken[want]++
		if _, err := openTree(root, witnesses); (err == nil) != want {
			t.Fatalf("seed %d: openTree = %v, and package trie takes the proofs: %v", seed, err, want)
		}
	}
	if taken[true] < 1000 || taken[false] < 20000 {
		t.Fatalf("proofs taken and refused: %v", taken)
	}
}

// damage changes one thing of w, which may leave it as it is.
func (s *provenState) damage(w *codec.WitnessEntry) {
	switch s.rnd.IntN(12) {
	case 0:
		if len(w.Proof) > 0 {
			w.Proof[s.rnd.IntN(len(w.Proof))] ^= 1 << s.rnd.IntN(8)
		}
	case 1:
		w.Proof = w.Proof[:s.rnd.IntN(len(w.Proof)+1)]
	case 2:
		w.Proof = append(w.Proof, make([]byte, 1+s.rnd.IntN(68))...)
	case 3:
		w.Proof = s.witness(s.path()).Proof
	case 4:
		w.DerivedKey = s.path()
	case 5: // another kind of proof
		if len(w.Proof) > 0 {
			w.Proof[0] = byte(s.rnd.IntN(4))
		}
	case 6: // a sibling that is no hash
		if len(w.Proof) >= 65 {
			clear(w.Proof[33:65])
		}
	case 7:
		w.Value = append(bytes.Clone(w.Value), 1)
		w.ValueLen ^= uint32(s.rnd.IntN(2))
		w.ValueHash[s.rnd.IntN(32)] ^= byte(s.rnd.IntN(2))
	case 8: // the walk passes another level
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
	case 9: // the walk goes on below its leaf
		if level := 224 + s.rnd.IntN(32); len(w.Proof) >= 33 && w.Proof[1+level/8]&(0x80>>(level%8)) == 0 {
			w.Proof[1+level/8] |= 0x80 >> (level % 8)
			w.Proof = slices.Insert(w.Proof, 33, bytes.Repeat([]byte{1}, 32)...)
		}
	case 10:
		w.Proof = make([]byte, 33)
	case 11: // the right proof, said to prove something else
		w.Form = codec.WitnessForm(s.rnd.IntN(3))
		switch s.rnd.IntN(3) {
		case 0:
			w.Value, w.ValueLen, w.ValueHash = []byte{}, 0, sha3.Sum256(nil)
		case 1:
			// The leaf that stands in an absent key's place has these.
			if n := len(w.Proof); n >= 33+68 {
				w.ValueLen, w.ValueHash = binary.BigEndian.Uint32(w.Proof[n-36:]), types.Hash(w.Proof[n-32:])
			}
		}
	}
}

// TestProvenTreeOfEveryLevel has a tree in which the walk to one key passes
// all 256 levels.
func TestProvenTreeOfEveryLevel(t *testing.T) {
	s := newProvenState(1, 0)
	one := func(level int) (p trie.Path) {
		p[level/8] = 0x80 >> (level % 8)
		return p
	}
	s.write(trie.Path{}, []byte{1})
	for level := range 256 {
		s.write(one(level), []byte{2})
	}
	keys := []trie.Path{{}, one(255), one(254), one(100), one(0)}
	var witnesses []codec.WitnessEntry
	for _, p := range keys {
		witnesses = append(witnesses, s.witness(p))
	}
	for change := range 1 << len(keys) { // which of the keys to delete
		tree, err := openTree(s.tree.Root(), witnesses)
		if err != nil {
			t.Fatal(err)
		}
		for i, p := range keys {
			value := []byte{3}
			if change>>i&1 == 1 {
				value = nil
			}
			s.write(p, value)
			if err := tree.write(p, value); err != nil {
				t.Fatal(err)
			}
		}
		if got := tree.rootHash(); got != s.tree.Root() {
			t.Fatalf("deleting %05b: root = %s, want %s", change, got, s.tree.Root())
		}
		for i, p := range keys {
			value := []byte{2}
			if i == 0 {
				value = []byte{1}
			}
			s.write(p, value)
		}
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
