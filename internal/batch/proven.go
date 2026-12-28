package batch

import (
	"encoding/binary"
	"errors"
	"fmt"
	"math/bits"

	"github.com/zenon-network/go-zenon/common/trie"
	"github.com/zenon-network/go-zenon/common/types"

	"github.com/Zeno-L2/zeno-executor/internal/codec"
)

// pathBits is the number of bits of a key's path.
const pathBits = 8 * types.HashSize

var (
	errProof  = errors.New("batch: not a proof of what it is said to prove")
	errClosed = errors.New("batch: no proof shows this part of the state")
)

// provenTree is the part of a state tree that proofs show. The rest is
// only hashes in it. A write to a key that has a proof, of its value or of
// its absence, needs nothing more, so the root after an input follows from
// the input's witnesses and its state diff.
type provenTree struct{ root *provenNode } // nil for a tree without a leaf

// provenNode is a leaf, a branch, or what no proof opened.
type provenNode struct {
	// hash is zero for a branch whose hash is not known yet, or no longer.
	hash types.Hash
	// path is the path of a leaf below the node. Every path below agrees with
	// it in the first shared bits: up to the bit a branch parts at, all of
	// them for a leaf, and up to the parent's bit in what no proof opened.
	path        types.Hash
	shared      int
	left, right *provenNode // of a branch only
}

func (n *provenNode) isLeaf() bool   { return n.shared == pathBits && n.left == nil }
func (n *provenNode) isBranch() bool { return n.left != nil }

// openTree checks each witness against root and returns what they show.
func openTree(root types.Hash, witnesses []codec.WitnessEntry) (*provenTree, error) {
	t := &provenTree{}
	if !root.IsZero() {
		t.root = &provenNode{hash: root}
	}
	for _, w := range witnesses {
		if err := t.open(w); err != nil {
			return nil, fmt.Errorf("key %x: %w", w.DerivedKey, err)
		}
	}
	// Only now is each branch hashed, once for all the proofs that pass it.
	if t.root != nil && !t.root.holds() {
		return nil, errProof
	}
	return t, nil
}

// open adds the walk of one proof. It leaves open whether the hashes of the
// branches are right.
func (t *provenTree) open(w codec.WitnessEntry) error {
	end, levels, siblings, err := readProof(w)
	if err != nil {
		return err
	}
	if end == nil || t.root == nil {
		if end == nil && t.root == nil {
			return nil
		}
		return errProof
	}
	at := &t.root
	for i, level := range levels {
		n := *at
		if n.isBranch() && n.shared != level {
			return errProof
		}
		if !n.isBranch() {
			other := end.path
			other[level/8] ^= 0x80 >> (level % 8)
			on, off := &provenNode{shared: level + 1, path: end.path}, &provenNode{shared: level + 1, path: other}
			n.path, n.shared, n.left, n.right = end.path, level, on, off
			if pathBit(end.path, level) {
				n.left, n.right = off, on
			}
		}
		on, off := n.sides(end.path)
		if !(*off).is(siblings[len(siblings)-1-i]) {
			return errProof
		}
		at = on
	}
	n := *at
	if n.isBranch() || !n.is(end.hash) {
		return errProof
	}
	*n = *end
	return nil
}

// is says that the node has this hash. For a branch that is not hashed yet
// it is noted, for holds.
func (n *provenNode) is(hash types.Hash) bool {
	if n.hash.IsZero() {
		n.hash = hash
	}
	return n.hash == hash
}

// holds hashes every branch below n, and n, and reports whether each has the
// hash that was said.
func (n *provenNode) holds() bool {
	if !n.isBranch() {
		return true
	}
	return n.left.holds() && n.right.holds() &&
		n.is(trie.InternalHash(uint8(n.shared), n.left.hash, n.right.hash))
}

// sides returns the child of a branch that path leads to, and the other.
func (n *provenNode) sides(path types.Hash) (on, off **provenNode) {
	if pathBit(path, n.shared) {
		return &n.right, &n.left
	}
	return &n.left, &n.right
}

// write puts value at path, or deletes the leaf there when value is nil.
func (t *provenTree) write(path trie.Path, value []byte) (err error) {
	if value == nil {
		t.root, err = t.root.without(types.Hash(path))
	} else {
		t.root, err = t.root.with(newLeaf(types.Hash(path), uint32(len(value)), types.NewHash(value)))
	}
	return err
}

func (n *provenNode) with(leaf *provenNode) (*provenNode, error) {
	if n == nil {
		return leaf, nil
	}
	if part := firstDifference(n.path, leaf.path); part < n.shared {
		above := &provenNode{path: leaf.path, shared: part, left: leaf, right: n}
		if pathBit(leaf.path, part) {
			above.left, above.right = n, leaf
		}
		return above, nil
	}
	if n.isLeaf() {
		return leaf, nil
	}
	if !n.isBranch() {
		return nil, errClosed
	}
	on, _ := n.sides(leaf.path)
	next, err := (*on).with(leaf)
	if err != nil {
		return nil, err
	}
	*on, n.hash = next, types.Hash{}
	return n, nil
}

func (n *provenNode) without(path types.Hash) (*provenNode, error) {
	if n == nil || firstDifference(n.path, path) < n.shared {
		return n, nil
	}
	if n.isLeaf() {
		return nil, nil
	}
	if !n.isBranch() {
		return nil, errClosed
	}
	on, off := n.sides(path)
	next, err := (*on).without(path)
	if err != nil {
		return nil, err
	}
	if next == nil {
		// The sibling takes the branch's place, whatever it is.
		return *off, nil
	}
	*on, n.hash = next, types.Hash{}
	return n, nil
}

// rootHash is the root of the whole tree.
func (t *provenTree) rootHash() types.Hash {
	if t.root == nil {
		return types.Hash{}
	}
	return t.root.sum()
}

func (n *provenNode) sum() types.Hash {
	if n.hash.IsZero() {
		n.hash = trie.InternalHash(uint8(n.shared), n.left.sum(), n.right.sum())
	}
	return n.hash
}

// readProof reads w's proof, whose layout is in package trie: the leaf its
// walk ends at, or nil in a tree without one, the levels it passes from the
// root down, and the siblings it leaves aside from the leaf up.
func readProof(w codec.WitnessEntry) (end *provenNode, levels []int, siblings []types.Hash, err error) {
	const (
		empty, present, absent = 0, 1, 2
		header                 = 1 + pathBits/8
		leaf                   = types.HashSize + 4 + types.HashSize
	)
	if len(w.Proof) < header {
		return nil, nil, nil, errProof
	}
	var walk types.Hash
	copy(walk[:], w.Proof[1:])
	levels = make([]int, 0, len(w.Proof)/types.HashSize)
	for level := range pathBits {
		if pathBit(walk, level) {
			levels = append(levels, level)
		}
	}
	rest := w.Proof[header:]
	if len(rest) < len(levels)*types.HashSize {
		return nil, nil, nil, errProof
	}
	siblings = make([]types.Hash, len(levels))
	for i := range siblings {
		rest = rest[copy(siblings[i][:], rest):]
		if siblings[i].IsZero() {
			return nil, nil, nil, errProof
		}
	}

	key := types.Hash(w.DerivedKey)
	switch kind := w.Proof[0]; {
	case kind == empty && w.Form == codec.WitnessAbsent && len(levels) == 0 && len(rest) == 0:
		return nil, nil, nil, nil
	case kind == present && w.Form == codec.WitnessValue && len(rest) == 0:
		return newLeaf(key, uint32(len(w.Value)), types.NewHash(w.Value)), levels, siblings, nil
	case kind == present && w.Form == codec.WitnessLengthAndHash && len(rest) == 0:
		return newLeaf(key, w.ValueLen, w.ValueHash), levels, siblings, nil
	case kind == absent && w.Form == codec.WitnessAbsent && len(rest) == leaf:
		// The walk to an absent key ends at another key's leaf. This one
		// has to take the same turns.
		var path, valueHash types.Hash
		copy(path[:], rest)
		copy(valueHash[:], rest[types.HashSize+4:])
		for _, level := range levels {
			if pathBit(path, level) != pathBit(key, level) {
				return nil, nil, nil, errProof
			}
		}
		if path == key {
			return nil, nil, nil, errProof
		}
		return newLeaf(path, binary.BigEndian.Uint32(rest[types.HashSize:]), valueHash), levels, siblings, nil
	}
	return nil, nil, nil, errProof
}

// newLeaf is trie.LeafHash from the value's length and hash, which package
// trie does not export.
func newLeaf(path types.Hash, length uint32, valueHash types.Hash) *provenNode {
	b := make([]byte, 0, 1+types.HashSize+4+types.HashSize)
	b = append(append(b, 0), path[:]...)
	b = append(binary.BigEndian.AppendUint32(b, length), valueHash[:]...)
	return &provenNode{hash: types.NewHash(b), path: path, shared: pathBits}
}

// pathBit is the bit of path at level, the highest of the first byte being
// 0. A set one leads to the right.
func pathBit(path types.Hash, level int) bool {
	return path[level/8]&(0x80>>(level%8)) != 0
}

// firstDifference is the first bit a and b differ in, or pathBits.
func firstDifference(a, b types.Hash) int {
	for i := range a {
		if x := a[i] ^ b[i]; x != 0 {
			return 8*i + bits.LeadingZeros8(x)
		}
	}
	return pathBits
}
