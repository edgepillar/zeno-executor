package runtime

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"math/big"
	"math/rand"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/zenon-network/go-zenon/chain/nom"
	"github.com/zenon-network/go-zenon/common/crypto"
	"github.com/zenon-network/go-zenon/common/trie"
	"github.com/zenon-network/go-zenon/common/types"
	"github.com/zenon-network/go-zenon/vm/embedded/definition"

	"github.com/Zeno-L2/zeno-executor/internal/batch"
	"github.com/Zeno-L2/zeno-executor/internal/codec"
	"github.com/Zeno-L2/zeno-executor/internal/ledger"
	"github.com/Zeno-L2/zeno-executor/internal/recovery"
	"github.com/Zeno-L2/zeno-executor/internal/stfworker"
	"github.com/Zeno-L2/zeno-executor/plugins/wasm"
)

// echoModule is a contract that returns its payload as its effects: the
// payload stands behind the 254 bytes of the frame.
func echoModule(nonce byte) []byte {
	// i64.const 254<<32; local.get 1; i32.const 254; i32.sub;
	// i64.extend_i32_u; i64.or
	body := append([]byte{0x42}, leb(254<<32)...)
	body = append(append(body, 0x20, 0x01, 0x41), leb(254)...)
	return module(nonce, append(body, 0x6B, 0xAD, 0x84))
}

// revertModule is a contract that ends every call with the abort code nonce.
func revertModule(nonce byte) []byte {
	return module(nonce, append([]byte{0x42}, leb(-int64(nonce))...))
}

func leb(v int64) (b []byte) {
	for {
		c := byte(v & 0x7f)
		v >>= 7
		if v == 0 && c&0x40 == 0 || v == -1 && c&0x40 != 0 {
			return append(b, c)
		}
		b = append(b, c|0x80)
	}
}

// module is a contract whose code is body, with nonce in its memory.
func module(nonce byte, body []byte) []byte {
	section := func(id byte, body []byte) []byte { return append([]byte{id, byte(len(body))}, body...) }
	body = append(append([]byte{0x00}, body...), 0x0B)
	out := []byte{0x00, 'a', 's', 'm', 0x01, 0x00, 0x00, 0x00}
	out = append(out, section(1, []byte{0x01, 0x60, 0x02, 0x7F, 0x7F, 0x01, 0x7E})...)
	out = append(out, section(3, []byte{0x01, 0x00})...)
	out = append(out, section(5, []byte{0x01, 0x00, 0x01})...)
	out = append(out, section(7, append(append([]byte{0x02, 0x06}, "memory\x02\x00\x03run"...), 0x00, 0x00))...)
	out = append(out, section(10, append([]byte{0x01, byte(len(body))}, body...))...)
	return append(out, section(11, []byte{0x01, 0x00, 0x41, 0x00, 0x0B, 0x01, nonce})...)
}

// worldSend is an input's send and the heights of it and its receive.
type worldSend struct {
	index          uint64
	sent, received uint64
	block          *nom.AccountBlock
	chunked        []ledger.SendRef
	sources        []*nom.AccountBlock
}

// capsAt is Settlement's AssetConfig of each asset at one momentum.
type capsAt map[codec.AssetID]codec.U256

func (c capsAt) leaves() (paths []trie.Path, values [][]byte) {
	for asset, amount := range c {
		raw := append(append([]byte{0x03}, types.SettlementContract.Bytes()...), 0x04)
		raw = append(raw, definition.AssetConfigKey(1, types.Hash(asset))...)
		paths, values = append(paths, trie.Path(types.NewHash(raw))), append(values, amount[:])
	}
	return append(paths, trie.Path{0x77}), append(values, []byte{1})
}

// stfWorld is an L1 with one domain of WASM contracts, the reference
// batches of the Go STF over any range of its inputs, and what another
// executor and the one under test had accepted.
type stfWorld struct {
	seed   int64
	t      *testing.T
	random *rand.Rand

	moms    []*nom.DetailedMomentum
	entries map[uint64][]ledger.AssignmentEntry
	caps    []capsAt // by height
	configs [2]codec.RuntimeConfig
	change  uint64 // the first height under configs[1]

	inputs   []ledger.Input // in order
	received []uint64       // the height each is received at
	records  []batch.Record // what the Go STF made of each
	driver   *batch.Driver

	blocks  map[uint64][]*nom.AccountBlock
	sends   []worldSend
	heights uint64
	version map[uint64]uint64 // how many reorgs each height went through
	reads   atomic.Int64      // of caps

	// kept is the lowest height whose state the node has. A start moves it
	// up to just below the cursor.
	kept atomic.Uint64

	// ahead, when set, runs once, before the first answer about a momentum
	// above the height above.
	ahead atomic.Pointer[func()]
	above uint64
	// behind is the cursor at the last reorg ahead of the executor. While it
	// stays there, the executor may have re-cut its batches after the chain
	// before, and not have said so. Were one of those from before that
	// accepted now, it would halt: it takes a batch of its own pillar that
	// it does not have for a fault, and rightly so in every other case.
	behind recovery.Position

	mu       sync.Mutex
	frontier uint64
	depth    uint64
	accepted []*definition.BatchEntry
	at       []uint64 // the height each was accepted at
	nextIn   int      // the first input no accepted batch has
	// ever is every batch that was accepted on some chain.
	ever map[uint64][]*definition.BatchEntry

	reorgs atomic.Uint64
}

func (w *stfWorld) chance(percent int) bool { return w.random.Intn(100) < percent }

func (w *stfWorld) FrontierHeight() (uint64, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.frontier, nil
}

func (w *stfWorld) DetailedMomentumsByHeight(height, count uint64) ([]*nom.DetailedMomentum, error) {
	if height > w.above {
		if f := w.ahead.Swap(nil); f != nil {
			(*f)()
		}
	}
	from := min(height-1, uint64(len(w.moms)))
	return w.moms[from:min(from+count, uint64(len(w.moms)))], nil
}

// has fails when the node has dropped the state at height.
func (w *stfWorld) has(height uint64) error {
	if kept := w.kept.Load(); height < kept {
		return fmt.Errorf("the node has no state at height %d, only from %d on", height, kept)
	}
	return nil
}

func (w *stfWorld) Assignment(_ uint32, height uint64, hash types.Hash, next uint64) ([]ledger.AssignmentEntry, error) {
	if err := w.has(height); err != nil {
		return nil, err
	}
	if w.moms[height-1].Momentum.Hash != hash {
		return nil, errors.New("another momentum")
	}
	return w.entries[height], nil
}

func (w *stfWorld) RuntimeConfigs(_ uint32, height uint64, _, _ types.Hash) (ledger.RuntimeConfigs, error) {
	if err := w.has(height); err != nil {
		return ledger.RuntimeConfigs{}, err
	}
	at := func(h uint64) codec.RuntimeConfig {
		if h < w.change {
			return w.configs[0]
		}
		return w.configs[1]
	}
	out := ledger.RuntimeConfigs{After: at(height)}
	if height > 1 {
		out.Before = at(height - 1)
	}
	return out, nil
}

func (w *stfWorld) MaxBatchWithdrawals(_ uint32, height uint64, _ types.Hash, assets []codec.AssetID) ([]codec.U256, error) {
	out := make([]codec.U256, len(assets))
	for i, a := range assets {
		out[i] = w.caps[height][a]
	}
	return out, nil
}

// flakyCaps is the source the executor under test has. Now and then a
// read fails, and a few times in a world three in a row do, which end
// the run.
type flakyCaps struct{ *stfWorld }

func (f flakyCaps) fails(height uint64) error {
	if n := f.reads.Add(1); n%29 == 28 || n < 600 && n%181 > 177 {
		return errors.New("the node is away")
	}
	return f.has(height)
}

func (f flakyCaps) MaxBatchWithdrawals(id uint32, height uint64, hash types.Hash, assets []codec.AssetID) ([]codec.U256, error) {
	if err := f.fails(height); err != nil {
		return nil, err
	}
	return f.stfWorld.MaxBatchWithdrawals(id, height, hash, assets)
}

func (f flakyCaps) ProveCaps(id uint32, height uint64, hash types.Hash, assets []codec.AssetID) (ledger.CapRead, error) {
	if err := f.fails(height); err != nil {
		return ledger.CapRead{}, err
	}
	return f.stfWorld.ProveCaps(id, height, hash, assets)
}

func (w *stfWorld) ProveCaps(_ uint32, height uint64, hash types.Hash, assets []codec.AssetID) (ledger.CapRead, error) {
	m := w.moms[height-1].Momentum
	if m.Hash != hash {
		return ledger.CapRead{}, errors.New("another momentum")
	}
	out := ledger.CapRead{Header: *m.SignedHeader()}
	paths, values := w.caps[height].leaves()
	for _, asset := range assets {
		one, _ := capsAt{asset: {}}.leaves()
		present, value, proof, err := trie.ProveByPath(paths, values, one[0])
		if err != nil {
			return ledger.CapRead{}, err
		}
		c := ledger.CapProof{Proof: proof}
		if present {
			c.Value = value
		}
		out.Caps = append(out.Caps, c)
	}
	return out, nil
}

// confirmed is how many batches are accepted at the confirmed height.
func (w *stfWorld) confirmed() uint64 {
	n := uint64(0)
	for n < uint64(len(w.at)) && w.at[n]+w.depth <= w.frontier {
		n++
	}
	return n
}

func (w *stfWorld) NextBatchID(uint32) (uint64, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.confirmed(), nil
}

func (w *stfWorld) AcceptedAt(_ uint32, height uint64, hash types.Hash) (uint64, error) {
	if err := w.has(height); err != nil {
		return 0, err
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	if height+w.depth > w.frontier || w.moms[height-1].Momentum.Hash != hash {
		return 0, errors.New("no such confirmed momentum")
	}
	if w.reads.Add(1)%31 == 30 {
		return 0, errors.New("the node is away")
	}
	n := uint64(0)
	for n < uint64(len(w.at)) && w.at[n] <= height {
		n++
	}
	return n, nil
}

func (w *stfWorld) AcceptedEntries(_ uint32, from uint64) (uint64, []*definition.BatchEntry, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	next := w.confirmed()
	if from >= next {
		return next, nil, nil
	}
	return next, slices.Clone(w.accepted[from:min(next, from+64)]), nil
}

// finality is how many momenta after its acceptance a batch is final.
const finality = 6

func (w *stfWorld) FinalizedAnchor(uint32) (recovery.Anchor, bool, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	var out recovery.Anchor
	ok := false
	for i, at := range w.at {
		if at+finality+w.depth <= w.frontier {
			out, ok = recovery.Anchor{PostStateRoot: w.accepted[i].PostStateRoot, LastInputSeq: w.accepted[i].LastInputSeq}, true
		}
	}
	return out, ok, nil
}

func small(v int) (out codec.U256) {
	binary.BigEndian.PutUint64(out[24:], uint64(v))
	return out
}

// newSTFWorld builds the chain of a seed.
func newSTFWorld(t *testing.T, seed int64, heights uint64, depth uint64) *stfWorld {
	w := &stfWorld{seed: seed, t: t, random: rand.New(rand.NewSource(seed)), entries: map[uint64][]ledger.AssignmentEntry{}, depth: depth}
	r := w.random
	wide := codec.Phase1RuntimeConfig()
	wide.MaxInputGas *= 2
	w.configs = [2]codec.RuntimeConfig{codec.Phase1RuntimeConfig(), wide}
	w.change = uint64(r.Intn(int(heights) + 2))

	// Every input's receive comes first: its global index, which the
	// contracts' effects name, counts receives.
	var plans []worldSend
	index := uint64(0)
	busy := map[uint64]bool{} // a cap change here would fall between a send and its receive
	for h := uint64(1); h <= heights; h++ {
		n := r.Intn(4)
		if w.chance(4) {
			n = 40 + r.Intn(60)
		}
		for range n {
			if w.chance(30) {
				index++ // of another domain
			}
			p := worldSend{index: index, received: h, sent: h}
			if w.chance(25) {
				p.sent = max(1, h-min(h-1, uint64(1+r.Intn(3))))
			}
			for c := p.sent + 1; c <= p.received; c++ {
				busy[c] = true
			}
			plans = append(plans, p)
			index++
		}
	}

	assets := []codec.AssetID{{31: 1}, {31: 2}, {31: 3}}
	now := capsAt{assets[0]: small(100), assets[1]: {0: 0xFF}}
	w.caps = []capsAt{nil}
	for h := uint64(1); h <= heights; h++ {
		if !busy[h] && w.chance(15) {
			now = capsAt{assets[0]: small(100 + int(h)), assets[1]: now[assets[1]]}
			if w.chance(50) {
				now[assets[2]] = small(50)
			}
		}
		w.caps = append(w.caps, now)
	}

	type contract struct {
		id      types.Hash
		custody map[codec.AssetID]int
	}
	var contracts []contract
	chainID := types.BytesToHashPanic(crypto.Hash([]byte("ZENON_WASM_L2:"), []byte("testnet")))
	blocks := map[uint64][]*nom.AccountBlock{}
	var counter uint64
	send := func(h uint64, from types.Address, method string, asset codec.AssetID, amount int, args ...any) *nom.AccountBlock {
		counter++
		b := &nom.AccountBlock{
			BlockType: nom.BlockTypeUserSend, Address: from, ToAddress: types.SettlementContract, Height: counter,
			Hash: types.NewHash(binary.BigEndian.AppendUint64([]byte{byte(seed)}, counter)), Amount: big.NewInt(int64(amount)),
			TotalPlasma: uint64(21000 + r.Intn(1000)), Data: definition.ABISettlement.PackMethodPanic(method, args...),
		}
		copy(b.TokenStandard[:], asset[len(asset)-len(b.TokenStandard):])
		blocks[h] = append(blocks[h], b)
		return b
	}
	assetOf := func(a codec.AssetID) codec.AssetID {
		var zts types.ZenonTokenStandard
		copy(zts[:], a[len(a)-len(zts):])
		return codec.AssetIDFromZTS(zts)
	}
	for _, a := range assets {
		if assetOf(a) != a {
			t.Fatalf("asset %x is no token", a)
		}
	}
	for n, p := range plans {
		s := p
		from := types.Address{0, 1 + byte(r.Intn(3))}
		cfg := w.configs[1]
		if p.received < w.change {
			cfg = w.configs[0]
		}
		switch {
		case n == 0 || w.chance(6):
			metadata := codec.ContractMetadata{Version: codec.ContractMetadataVersion, UpgradePolicy: codec.PolicyImmutable}.Encode()
			code := echoModule(byte(len(contracts)))
			if n > 0 && w.chance(15) {
				code = revertModule(1 + byte(len(contracts)))
			}
			payload := codec.DeployerCall{Op: codec.DeployerDeploy, Metadata: metadata, Bytecode: code}.Encode()
			hash := types.NewHash(payload)
			start := send(p.sent, from, definition.SettlementChunkedInputStartMethodName, codec.AssetID{}, 0, uint32(1), codec.WasmDeployer, uint64(5_000_000), hash, uint64(len(payload)), uint32(1))
			chunk := send(p.sent, from, definition.SettlementChunkedInputChunkMethodName, codec.AssetID{}, 0, uint32(1), hash, uint32(0), types.NewHash(payload), payload)
			s.block = send(p.sent, from, definition.SettlementChunkedInputFinalizeMethodName, codec.AssetID{}, 0, uint32(1), hash)
			s.sources = []*nom.AccountBlock{start, chunk}
			for _, b := range s.sources {
				s.chunked = append(s.chunked, ledger.SendRef{Hash: b.Hash, Height: p.sent})
			}
			id := types.BytesToHashPanic(crypto.Hash(from[:], binary.BigEndian.AppendUint64(nil, p.index), chainID[:]))
			contracts = append(contracts, contract{id: id, custody: map[codec.AssetID]int{}})
		case n == 1 || w.chance(8):
			c := contracts[r.Intn(len(contracts))]
			s.block = send(p.sent, from, definition.SettlementBuyStorageMethodName, codec.AssetID{}, 1+r.Intn(50), uint32(1), c.id, uint64(2000+r.Intn(4000)))
		case w.chance(8):
			s.block = send(p.sent, from, definition.SettlementDepositMethodName, assets[r.Intn(3)], 1+r.Intn(99), uint32(1), types.Hash{9}, uint64(1000))
		default:
			c := contracts[r.Intn(len(contracts))]
			asset, amount := assets[r.Intn(3)], 0
			if w.chance(50) {
				amount = 1 + r.Intn(120)
			}
			eff := codec.ContractEffects{Version: codec.ExecutionResultVersion, GlobalInputIndex: p.index}
			for _, k := range r.Perm(6)[:r.Intn(4)] {
				e := codec.LocalStateDiffEntry{LocalKey: []byte{byte('a' + k)}}
				if w.chance(60) {
					// Few values, so that states come back.
					e.Value = bytes.Repeat([]byte{byte(r.Intn(2))}, 1+r.Intn(3)*20)
				}
				eff.StateDiff = append(eff.StateDiff, e)
			}
			for i := range r.Intn(3) {
				eff.Events = append(eff.Events, codec.Event{ContractID: c.id, InputIndex: p.index, EventIndex: uint32(i), Data: []byte("event")})
			}
			claimed := amount
			if w.chance(20) {
				claimed /= 2
			}
			eff.ClaimedDeposit = small(claimed)
			had := map[codec.AssetID]int{}
			for a, v := range c.custody {
				had[a] = v
			}
			c.custody[asset] += claimed
			for range r.Intn(3) {
				a := assets[r.Intn(3)]
				v := c.custody[a]
				if v == 0 {
					continue
				}
				take := 1 + r.Intn(v)
				m := codec.OutboxMessage{SourceContract: c.id, InputIndex: p.index, OutboxIndex: uint32(len(eff.Outbox)), Target: codec.L1Withdrawal{RecipientL1: types.Address{0, 0x55}, Asset: a, Amount: small(take)}}
				if w.chance(25) {
					m.Target = codec.L1Burn{Asset: a, Amount: small(take)}
				}
				eff.Outbox = append(eff.Outbox, m)
				c.custody[a] -= take
			}
			limit := uint64(3_000_000)
			if w.chance(8) {
				limit = uint64(r.Intn(60_000)) // too little for some
			}
			payload, err := eff.Encode(cfg)
			if err != nil {
				t.Fatal(err)
			}
			s.block = send(p.sent, from, definition.SettlementCallL2MethodName, asset, amount, uint32(1), c.id, limit, payload)
		}
		w.sends = append(w.sends, s)
	}
	for range 600 {
		w.caps = append(w.caps, now)
	}
	w.blocks, w.heights, w.version = blocks, heights, map[uint64]uint64{}
	w.seal(math.MaxUint64)
	return w
}

// seal makes the chain of the sends, or makes it anew after a reorg
// whose first other momentum is at height fork.
func (w *stfWorld) seal(fork uint64) {
	w.moms, w.entries, w.inputs, w.received, w.records = nil, map[uint64][]ledger.AssignmentEntry{}, nil, nil, nil
	// The chain goes on without inputs: an executor looks for accepted
	// batches as often as it consumes a momentum.
	prev := types.Hash{}
	for h := uint64(1); h <= w.heights+600; h++ {
		bs := append(slices.Clone(w.blocks[h]), &nom.AccountBlock{Address: types.SettlementContract, Height: h, Hash: types.NewHash(binary.BigEndian.AppendUint64([]byte("settlement"), h))})
		m := &nom.Momentum{Version: nom.StateRootMomentumVersion, ChainIdentifier: 1, PreviousHash: prev, Height: h, TimestampUnix: 1000 + h, Content: nom.NewMomentumContent(bs)}
		if h >= fork {
			w.version[h]++
		}
		m.TimestampUnix += 5000 * w.version[h]
		paths, values := w.caps[h].leaves()
		root, err := trie.RootOfLeaves(paths, values)
		if err != nil {
			w.t.Fatal(err)
		}
		m.StateRoot = root
		m.Hash = m.ComputeHash()
		prev = m.Hash
		w.moms = append(w.moms, &nom.DetailedMomentum{Momentum: m, AccountBlocks: bs})
	}

	var trail ledger.InputTrail
	for n, s := range w.sends {
		cfg := w.configs[1]
		if s.received < w.change {
			cfg = w.configs[0]
		}
		in, err := ledger.DecodeAssignedInput(1, w.moms[s.sent-1], s.index, s.block.Hash, cfg, s.sources)
		if err != nil {
			w.t.Fatal(err)
		}
		if in.Ctx.MomentumHeight == trail.MomentumHeight {
			in.Ctx.MomentumInputOrdinal = trail.MomentumOrdinal + 1
		}
		trail = ledger.InputTrail{ChainValue: codec.NextInputChainValue(trail.ChainValue, in.Record()), MomentumHeight: in.Ctx.MomentumHeight, MomentumOrdinal: in.Ctx.MomentumInputOrdinal}
		w.entries[s.received] = append(w.entries[s.received], ledger.AssignmentEntry{
			Ordinal: uint64(n), GlobalInputIndex: s.index, SourceAccountBlockHash: s.block.Hash, SendMomentumHeight: s.sent,
			InputChainValueAfter: trail.ChainValue, Chunked: s.chunked,
		})
		in.Ctx.Caps = heightCaps{w, s.received}
		w.inputs, w.received = append(w.inputs, in), append(w.received, s.received)
	}
	w.reference()
}

// reorg replaces every momentum above parent, and with them what was
// accepted there.
func (w *stfWorld) reorg(parent uint64) (retracted int) {
	w.mu.Lock()
	defer w.mu.Unlock()
	kept := 0
	for kept < len(w.at) && w.at[kept] <= parent {
		kept++
	}
	retracted = len(w.at) - kept
	w.reorgs.Add(1)
	// Settlement receives some of the sends in another order.
	for i := 1; i < len(w.sends); i++ {
		a, b := &w.sends[i-1], &w.sends[i]
		if a.received == b.received && a.received > parent && w.chance(30) {
			a.sent, b.sent = b.sent, a.sent
			a.block, b.block = b.block, a.block
			a.chunked, b.chunked = b.chunked, a.chunked
			a.sources, b.sources = b.sources, a.sources
		}
	}
	w.accepted, w.at, w.nextIn = w.accepted[:kept], w.at[:kept], 0
	w.seal(parent + 1)
	if kept > 0 {
		for w.inputs[w.nextIn].Ctx.GlobalInputIndex != w.accepted[kept-1].LastInputSeq {
			w.nextIn++
		}
		w.nextIn++
	}
	return retracted
}

type heightCaps struct {
	w      *stfWorld
	height uint64
}

func (c heightCaps) MaxBatchWithdrawals(assets []codec.AssetID) ([]codec.U256, error) {
	return c.w.MaxBatchWithdrawals(1, c.height, types.Hash{}, assets)
}

type inputList struct{ rest []ledger.Input }

func (s *inputList) Next() (ledger.Input, bool, error) {
	if len(s.rest) == 0 {
		return ledger.Input{}, false, nil
	}
	in := s.rest[0]
	s.rest = s.rest[1:]
	return in, true, nil
}

type memStore map[types.Hash][]byte

func (m memStore) Put(hash types.Hash, b []byte) error       { m[hash] = b; return nil }
func (m memStore) Get(hash types.Hash) ([]byte, error)       { return m[hash], nil }
func (m memReceipts) Put(hash, _ types.Hash, b []byte) error { m[hash] = b; return nil }

type memReceipts map[types.Hash][]byte

// reference executes every input with the Go STF, one batch each.
func (w *stfWorld) reference() {
	// Not w.t.TempDir, which stays until the last chain: each reorg makes one.
	dir, err := os.MkdirTemp("", "reference")
	if err != nil {
		w.t.Fatal(err)
	}
	defer func() { _ = os.RemoveAll(dir) }()
	plugin, err := wasm.New(wasm.Config{NetworkName: "testnet", CodeStorePath: dir})
	if err != nil {
		w.t.Fatal(err)
	}
	defer func() { _ = plugin.Close() }()
	bundles, receipts := memStore{}, memReceipts{}
	w.driver, err = batch.New(batch.Config{DomainID: 1, ExecutorID: types.Address{0x42}, Domain: plugin, Store: openEmptyStore(), Inputs: &inputList{w.inputs}, Bundles: bundles, Receipts: receipts})
	if err != nil {
		w.t.Fatal(err)
	}
	for _, in := range w.inputs {
		b, ok, err := w.driver.NextBatchTo(in.Ctx.GlobalInputIndex)
		if err != nil || !ok {
			w.t.Fatalf("reference of input %d: %v %v", in.Ctx.GlobalInputIndex, ok, err)
		}
		records, err := batch.Records(b.Commitment, b.Bundle, receipts[b.Commitment.DAHash], b.Fees)
		if err != nil {
			w.t.Fatal(err)
		}
		w.records = append(w.records, records...)
	}
}

// batchOf is the reference batch id over the inputs from n up to end.
func (w *stfWorld) batchOf(id uint64, from, to int) codec.BatchCommitment {
	b, err := w.driver.Assemble(id, w.records[from:to])
	if err != nil {
		w.t.Fatal(err)
	}
	return b.Commitment
}

// accept has Settlement accept one more batch, when it can: the one the
// executor under test has for that place, or one of another member.
func (w *stfWorld) accept(cfg Config) (own bool) {
	w.mu.Lock()
	defer w.mu.Unlock()
	id := uint64(len(w.accepted))
	end := w.nextIn
	below := w.frontier
	if w.frontier > 1 && w.chance(40) {
		below++ // with inputs received in the momentum that accepts it
	}
	for end < len(w.inputs) && w.received[end] < below && end-w.nextIn < batch.MaxBatchInputs {
		end++
	}
	if end == w.nextIn {
		return false
	}
	pillar := "dev2"
	layout := recovery.ResolveLayout(cfg.StoragePath, 1)
	// After a reorg the records are those of the other chain until the
	// executor has rolled back. A rollback writes the cursor first and
	// then removes the records above it, which are no batches of its own
	// any more.
	pos, here, err := recovery.ReadCursor(layout)
	here = err == nil && here && w.onChain(pos) && pos != w.behind
	if rec, ok, err := recovery.ReadBatchRecord(layout, id); err == nil && ok && here && id < pos.NextBatchID && w.chance(60) && rec.FirstInputSeq == w.inputs[w.nextIn].Ctx.GlobalInputIndex {
		for end = w.nextIn; w.inputs[end].Ctx.GlobalInputIndex != rec.LastInputSeq; {
			end++
		}
		end++
		pillar, own = cfg.PillarName, true
	} else {
		end = w.nextIn + 1 + w.random.Intn(end-w.nextIn)
	}
	e := entryOf(w.batchOf(id, w.nextIn, end))
	e.ExecutorPillar = pillar
	w.accepted, w.at, w.nextIn = append(w.accepted, e), append(w.at, w.frontier), end
	if w.ever == nil {
		w.ever = map[uint64][]*definition.BatchEntry{}
	}
	w.ever[id] = append(w.ever[id], e)
	return own
}

func (w *stfWorld) advance(n uint64) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.frontier += n
}

// worldRun runs one executor over a world.
type worldRun struct {
	w      *stfWorld
	cfg    Config
	plugin *wasm.Plugin
	binary string // of the STF worker; empty runs the Go STF

	pid    atomic.Int64 // of the STF worker, 0 until it runs
	anchor types.Hash
	moved  int // how often a start found another anchor than the one before

	cancel context.CancelFunc
	done   chan error

	// full is set when this run started without room for a further batch
	// and with nothing to follow. It must then stay at the input fullSeq
	// while Settlement's nextBatchId is fullNext.
	full              bool
	fullSeq, fullNext uint64

	// top is the highest cursor a reorg found, and again is set once a
	// reorg came before the executor was back there. An STF worker may
	// then have to be synced anew.
	top   uint64
	again bool
	// replaced is how many reorgs there had been when a run last ended
	// because one replaced accepted batches.
	replaced uint64
	syncs    int // how often it was
}

// checkRoom fails when the run went on without room.
func (r *worldRun) checkRoom() {
	pos, _, err := recovery.ReadCursor(recovery.ResolveLayout(r.cfg.StoragePath, 1))
	if err != nil {
		r.w.t.Fatal(err)
	}
	if next, _ := r.w.NextBatchID(1); r.full && next == r.fullNext && pos.LastInputSeq != r.fullSeq {
		r.w.t.Fatalf("without room above batch %d the run went on from input %d to %d", next, r.fullSeq, pos.LastInputSeq)
	}
}

func (r *worldRun) start() {
	layout := recovery.ResolveLayout(r.cfg.StoragePath, 1)
	pos, ok, err := recovery.ReadCursor(layout)
	if err != nil {
		r.w.t.Fatal(err)
	}
	// The next inputs were sent at most three momenta before their receive,
	// and the first question about Settlement is at the depth.
	r.w.kept.Store(0)
	if ok && r.w.onChain(pos) {
		r.w.kept.Store(pos.MomentumHeight - min(pos.MomentumHeight, r.cfg.ConfirmationDepth))
	}
	r.fullNext, _ = r.w.NextBatchID(1)
	r.fullSeq = pos.LastInputSeq
	r.full = ok && r.w.onChain(pos) && pos.NextBatchID >= r.fullNext+r.cfg.MaxPendingBatches && differs(r.w.t, layout, r.w.accepted[:r.fullNext]) < 0
	r.pid.Store(0)
	rt := New(r.cfg)
	if r.binary == "" {
		plugin, err := wasm.New(wasm.Config{NetworkName: "testnet", CodeStorePath: filepath.Join(r.cfg.StoragePath, "1", "wasm-code")})
		if err != nil {
			r.w.t.Fatal(err)
		}
		r.plugin = plugin
		rt.Register(plugin)
	}
	ctx, cancel := context.WithCancel(context.Background())
	r.cancel, r.done = cancel, make(chan error, 1)
	done := r.done
	go func() { done <- rt.Run(ctx) }()
}

// onChain reports whether pos is a position of the current chain, and not
// of one a reorg replaced.
func (w *stfWorld) onChain(pos recovery.Position) bool {
	return pos.MomentumHeight > 0 && w.moms[pos.MomentumHeight-1].Momentum.Hash == pos.MomentumHash
}

// synced does what a halt asks for when a second reorg went below the
// STF worker's durable root: it removes the domain's directory. It
// reports false for every other error.
func (r *worldRun) synced(err error) bool {
	if !errors.Is(err, recovery.ErrHalted) || r.binary == "" || !r.again || !strings.Contains(err.Error(), "the STF worker's durable root") || !strings.Contains(err.Error(), "and re-sync") {
		return false
	}
	// Once every accepted batch is confirmed, that is: the executor no
	// longer knows its own.
	for r.w.confirmed() < uint64(len(r.w.accepted)) {
		r.w.advance(1)
	}
	if err := os.RemoveAll(recovery.ResolveLayout(r.cfg.StoragePath, 1).Root); err != nil {
		r.w.t.Fatal(err)
	}
	r.cfg.RollbackReorg, r.anchor, r.top, r.again = nil, types.Hash{}, 0, false
	r.syncs++
	return true
}

// stop ends the run, as a stop or a crash of the STF worker does.
func (r *worldRun) stop(kill bool) {
	if kill {
		for r.pid.Load() == 0 {
			time.Sleep(time.Millisecond)
		}
		_ = syscall.Kill(int(r.pid.Load()), syscall.SIGKILL)
	} else {
		r.cancel()
	}
	select {
	case err := <-r.done:
		if !errors.Is(err, errReplaced) && !r.synced(err) && (errors.Is(err, recovery.ErrHalted) || !kill && err != nil && !errors.Is(err, recovery.ErrSourceUnavailable)) {
			r.w.t.Fatalf("Run: %v", err)
		}
	case <-time.After(20 * time.Second):
		r.w.t.Fatal("Run did not stop")
	}
	r.cancel()
	if r.plugin != nil {
		_ = r.plugin.Close()
	}
}

func TestSTFWorlds(t *testing.T) {
	binary := os.Getenv("STF_WORKER")
	if binary == "" && os.Getenv("STF_WORLDS") == "" {
		t.Skip("STF_WORKER names no STF worker")
	}
	pollInterval = 3 * time.Millisecond
	defer func() { pollInterval = time.Second }()
	defer func(n int) { commitInputInterval = n }(commitInputInterval)
	first, worlds := envInt("STF_FIRST", 1), envInt("STF_WORLDS", 20)
	if os.Getenv("STF_GO") != "" {
		binary = ""
	}
	counts := map[string]int{}
	for seed := first; seed < first+worlds; seed++ {
		began := time.Now()
		runWorld(t, int64(seed), binary, counts)
		if d := time.Since(began); d > 5*time.Second {
			t.Logf("world %d took %v", seed, d)
		}
	}
	t.Logf("%d worlds: %v", worlds, counts)
	if binary != "" && worlds >= 20 && counts["anchors seen at a start"] == 0 {
		t.Fatal("the durable root never moved: every start applied everything again")
	}
}

// differs is the first record on disk that is not its accepted batch, or
// -1. Boot deletes the records of finalized batches.
func differs(t *testing.T, l recovery.Layout, accepted []*definition.BatchEntry) int {
	for i, e := range accepted {
		rec, ok, err := recovery.ReadBatchRecord(l, uint64(i))
		if err != nil {
			t.Fatalf("record %d: %v", i, err)
		}
		if ok && (rec.DAHash != e.DaHash || rec.PostStateRoot != e.PostStateRoot || rec.LastInputSeq != e.LastInputSeq) {
			return i
		}
	}
	return -1
}

// reorg replaces the chain from below the stopped executor's cursor and
// allows the rollback. It returns 0 when there is no cursor to do it for.
func (r *worldRun) reorg(counts map[string]int) int {
	w := r.w
	layout := recovery.ResolveLayout(r.cfg.StoragePath, 1)
	pos, ok, err := recovery.ReadCursor(layout)
	if err != nil {
		w.t.Fatal(err)
	}
	window, err := recovery.ReadMomentumWindow(layout)
	if err != nil {
		w.t.Fatal(err)
	}
	// The run may have stopped before it rolled back from the last one.
	if !ok || len(window) < 2 || pos.MomentumHeight > w.heights || !w.onChain(pos) {
		return 0
	}
	parent := window[w.random.Intn(len(window)-1)].Height
	if parent+finality+w.depth < w.frontier {
		return 0 // it would take back what is final
	}
	if pos.MomentumHeight < r.top {
		r.again = true
		counts["reorgs before the executor recovered"]++
	}
	r.top = max(r.top, pos.MomentumHeight)
	counts["accepted batches taken back"] += w.reorg(parent)
	r.cfg.RollbackReorg = append(r.cfg.RollbackReorg, pos.MomentumHash)
	return 1
}

// reorgAhead starts the stopped executor behind a chain that went on, and
// replaces that chain above everything the executor has consumed, right
// after it has compared its batches with those accepted there. It rolls
// nothing back and is told nothing. It returns 0 when there is no cursor to
// do it for, or when the executor asks for no further momentum.
func (r *worldRun) reorgAhead(counts map[string]int) (reorgs int) {
	w := r.w
	pos, ok, err := recovery.ReadCursor(recovery.ResolveLayout(r.cfg.StoragePath, 1))
	if err != nil {
		w.t.Fatal(err)
	}
	if !ok || pos.MomentumHeight > w.heights || !w.onChain(pos) {
		r.start()
		return 0
	}
	for range 1 + w.random.Intn(8) {
		w.advance(1)
		if w.chance(50) {
			w.accept(r.cfg)
		}
	}
	lowest := max(pos.MomentumHeight, w.frontier-min(w.frontier, finality+w.depth))
	parent := lowest + uint64(w.random.Intn(int(w.frontier-lowest)))
	replaced := make(chan struct{})
	replace := func() {
		if pos.MomentumHeight < r.top {
			r.again = true
		}
		counts["accepted batches taken back"] += w.reorg(parent)
		w.behind = pos
		// The other member goes on in the momenta that are new.
		top := w.frontier
		at := func(h uint64) {
			w.mu.Lock()
			defer w.mu.Unlock()
			w.frontier = h
		}
		for h := parent + 1; h < top; h++ {
			at(h)
			if w.chance(60) {
				w.accept(r.cfg)
			}
		}
		at(top)
		close(replaced)
	}
	w.above = pos.MomentumHeight
	w.ahead.Store(&replace)
	r.start()
	select {
	case <-replaced:
		return 1
	case <-time.After(300 * time.Millisecond):
	}
	if w.ahead.Swap(nil) == nil {
		<-replaced
		return 1
	}
	return 0
}

func envInt(name string, or int) int {
	if n, err := strconv.Atoi(os.Getenv(name)); err == nil {
		return n
	}
	return or
}

func runWorld(t *testing.T, seed int64, binary string, counts map[string]int) {
	dir, err := os.MkdirTemp("", "world")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = os.RemoveAll(dir) }()
	const depth = 2
	heights := uint64(10 + rand.New(rand.NewSource(seed)).Intn(40))
	w := newSTFWorld(t, seed, heights, depth)
	commitInputInterval = []int{8, 40, 1024}[w.random.Intn(3)]
	r := &worldRun{w: w, binary: binary}
	r.cfg = Config{
		DomainID: 1, ExecutorID: types.Address{0x42}.String(), PillarName: "dev1", StoragePath: dir,
		STFSpecHash: types.Hash{0xAA}, ConfirmationDepth: depth, MaxPendingBatches: uint64([]int{2, 5, 1000}[w.random.Intn(3)]),
		Momenta: w, Assignments: w, Configs: w, Caps: flakyCaps{w}, Anchors: w, Cursor: w,
		Retry: recovery.RetryPolicy{SourceAttempts: 3, SourceInterval: time.Millisecond, AwaitDAAttempts: 1, AwaitDAInterval: time.Millisecond},
	}
	if binary != "" {
		r.cfg.StartSTF = func(state string) (*batch.STF, error) {
			sw, err := stfworker.Start(stfworker.Config{Binary: binary, DomainID: 1, NetworkName: "testnet", Directory: state})
			if err != nil {
				return nil, err
			}
			if a := sw.Hello().Anchor; a != r.anchor {
				r.anchor = a
				if a != sw.Hello().Genesis {
					r.moved++
				}
			}
			r.pid.Store(int64(sw.PID()))
			return batch.NewSTF(sw, 1, RetryCaps(flakyCaps{w}, r.cfg.Retry))
		}
	}
	r.start()
	reorgs := envInt("STF_REORGS", 7) // percent
	fail := func(format string, args ...any) {
		t.Fatalf("world %d: "+format, append([]any{seed}, args...)...)
	}
	var gateways *worldGateways
	if os.Getenv("STF_GATEWAY") != "" {
		gateways = newGateways(w, dir, counts, fail)
		defer gateways.close()
	}
	check := func() {
		select {
		case err := <-r.done:
			if errors.Is(err, errReplaced) {
				// The next start follows what is there now. Ending again
				// over the same chain would be a loop.
				if n := w.reorgs.Load(); r.replaced == n {
					fail("a second run ended over the reorg before: %v", err)
				} else {
					r.replaced = n
				}
				counts["runs a reorg ahead ended"]++
			} else if !r.synced(err) {
				if errors.Is(err, recovery.ErrHalted) || !errors.Is(err, recovery.ErrSourceUnavailable) {
					fail("Run ended: %v", err)
				}
				counts["L1 outages"]++
			}
			if r.plugin != nil {
				_ = r.plugin.Close()
			}
			r.start()
		default:
			r.checkRoom()
		}
	}
	for w.nextIn < len(w.inputs) || w.confirmed() < uint64(len(w.accepted)) {
		check()
		if gateways != nil {
			gateways.step(r)
		}
		if w.frontier < heights+depth || w.nextIn == len(w.inputs) || w.chance(20) {
			w.advance(1 + uint64(w.random.Intn(3)))
		}
		if w.chance(70) {
			time.Sleep(time.Duration(w.random.Intn(25)) * time.Millisecond)
		}
		if w.chance(45) {
			for range 1 + w.random.Intn(3) {
				if w.accept(r.cfg) {
					counts["own batches accepted"]++
				}
			}
		}
		if r.full {
			counts["starts without room"]++
			time.Sleep(30 * time.Millisecond)
			check()
			r.full = false
		}
		if w.chance(40) {
			// Let the executor get as far as the chain is.
			for until := time.Now().Add(300 * time.Millisecond); time.Now().Before(until); time.Sleep(2 * time.Millisecond) {
				pos, ok, err := recovery.ReadCursor(recovery.ResolveLayout(dir, 1))
				if err == nil && ok && pos.MomentumHeight+depth >= w.frontier {
					break
				}
			}
		}
		for w.frontier > 6 && w.chance(reorgs) {
			// A reorg takes back up to ConfirmationDepth momenta the
			// executor consumed, and the operator rolls it back. The next
			// one can come before it is where it was.
			r.stop(false)
			counts["reorgs"] += r.reorg(counts)
			r.start()
			time.Sleep(time.Duration(w.random.Intn(30)) * time.Millisecond)
		}
		if w.frontier > 6 && w.chance(reorgs) {
			r.stop(false)
			counts["reorgs ahead of the executor"] += r.reorgAhead(counts)
		}
		if w.chance(8) {
			kill := binary != "" && w.chance(50)
			r.stop(kill)
			if kill {
				counts["STF workers killed"]++
			} else {
				counts["restarts"]++
			}
			r.start()
		}
	}
	// The executor has to end with exactly the accepted batches.
	layout := recovery.ResolveLayout(dir, 1)
	deadline := time.Now().Add(20 * time.Second)
	// Nothing more is accepted, so nothing tells the executor when a reorg
	// ahead of it replaced batches it had matched. A restart does.
	restart := time.Now().Add(500 * time.Millisecond)
	for {
		if w.behind.MomentumHeight > 0 && time.Now().After(restart) {
			r.stop(false)
			r.start()
			counts["restarts at the end"]++
			w.behind, restart = recovery.Position{}, deadline
		}
		check()
		pos, ok, err := recovery.ReadCursor(layout)
		if err != nil {
			fail("cursor: %v", err)
		}
		last := w.accepted[len(w.accepted)-1]
		if ok && pos.NextBatchID == uint64(len(w.accepted)) && pos.LastInputSeq == last.LastInputSeq && differs(t, layout, w.accepted) < 0 {
			if pos.PostStateRoot != last.PostStateRoot {
				fail("root %s, want %s", pos.PostStateRoot, last.PostStateRoot)
			}
			break
		}
		if w.frontier < uint64(len(w.moms)) {
			w.advance(1)
		}
		if time.Now().After(deadline) {
			fail("cursor %+v, want %d batches up to input %d; record %d differs", pos, len(w.accepted), last.LastInputSeq, differs(t, layout, w.accepted))
		}
		time.Sleep(5 * time.Millisecond)
	}
	r.stop(false)
	r.start() // once more, over what is on disk
	time.Sleep(30 * time.Millisecond)
	check()
	r.stop(false)
	if i := differs(t, layout, w.accepted); i >= 0 {
		fail("record %d differs from the accepted batch", i)
	}
	if gateways != nil {
		gateways.end()
	}
	for i, e := range w.accepted {
		if _, err := os.Stat(recovery.BundlePath(layout.Bundles, e.DaHash)); err != nil {
			fail("bundle %d: %v", i, err)
		}
	}
	counts["inputs"] += len(w.inputs)
	counts["accepted batches"] += len(w.accepted)
	counts["anchors seen at a start"] += r.moved
	counts["domains synced anew"] += r.syncs
	for _, rec := range w.records {
		counts[fmt.Sprintf("status %d", rec.Status())]++
	}
}
