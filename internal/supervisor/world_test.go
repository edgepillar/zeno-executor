package supervisor

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"log"
	"math/big"
	"math/rand"
	"net"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/zenon-network/go-zenon/chain/nom"
	"github.com/zenon-network/go-zenon/common/types"
	"github.com/zenon-network/go-zenon/dp"
	"github.com/zenon-network/go-zenon/vm/constants"
	"github.com/zenon-network/go-zenon/vm/embedded/definition"
	"github.com/zenon-network/go-zenon/wallet"

	"github.com/Zeno-L2/zeno-executor/internal/batch"
	"github.com/Zeno-L2/zeno-executor/internal/codec"
	"github.com/Zeno-L2/zeno-executor/internal/ipc"
	"github.com/Zeno-L2/zeno-executor/internal/recovery"
	"github.com/Zeno-L2/zeno-executor/internal/settlement"
	"github.com/Zeno-L2/zeno-executor/internal/znnd"
)

// The random chains of TestSubmissionWorlds run the supervisor's submitter
// and its serving of the workers, with their logs and stores on disk,
// against a small L1: a node with a pool, Settlement's rules for batches,
// relays and releases, pauses, a second member, and a worker for each
// domain that reports what runtime's loop does. Reorgs up to
// confirmationDepth, lagging nodes, calls that fail, dynamic plasma prices
// and a process that dies at any call or write come on the way. The clock
// is the test's own, so a chain takes a fraction of a second.
//
// No domain may halt, and once the faults stop, every input has to end in
// an accepted batch and every withdrawal has to be registered and paid.
// Settlement may never refuse a send for what it holds, and without a
// lagging node it may see no batch or relay of the executor twice. A send
// with no outcome gives way only to a replacement of itself, and no
// receive gives two outcomes.
//
// SUB_WORLDS says how many chains and SUB_FIRST which is the first. With
// SUB_ALL the test goes on after one fails. SUB_TRACE names a file for the
// whole log of one that fails.

const (
	worldDepth    = 3
	worldFinality = 12 // momenta from acceptance to finality
	worldFallback = 14 // the Periphery delay T
	worldEpoch    = 40 // momenta of a fee epoch
	worldMe       = "dev1"
	worldOther    = "dev2"
)

func seqOf(d uint32, k int) uint64 { return uint64(k)*3 + uint64(d) }

func hashOf(parts ...uint64) types.Hash {
	var b []byte
	for _, p := range parts {
		b = binary.BigEndian.AppendUint64(b, p)
	}
	return types.NewHash(b)
}

// worldBatch is a batch over a domain's inputs [from, to).
type worldBatch struct {
	from, to int
	c        codec.BatchCommitment
	ws       []batch.Withdrawal
	ids      []types.Hash // of the withdrawals and burns, in order
	relay    []bool       // whether Settlement can register each
	burn     []bool
}

// messages is the outbox of input k of domain d.
func (w *subWorld) messages(d uint32, k int) []codec.OutboxMessage {
	r := rand.New(rand.NewSource(w.seed*7919 + int64(d)*104729 + int64(k)))
	var out []codec.OutboxMessage
	n := 0
	if r.Intn(100) < 45 {
		n = 1 + r.Intn(3)
	}
	if r.Intn(100) < 3 {
		n = 20
	}
	for i := range n {
		m := codec.OutboxMessage{SourceContract: types.Hash{9}, InputIndex: seqOf(d, k), OutboxIndex: uint32(i), Payload: []byte{}}
		amount := codec.U256{31: byte(1 + r.Intn(200))}
		if r.Intn(20) == 0 {
			amount = codec.U256{}
		}
		asset := assetN(byte(1 + r.Intn(2)))
		switch {
		case r.Intn(6) == 0:
			m.Target = codec.L1Burn{Asset: asset, Amount: amount}
		case r.Intn(20) == 0:
			m.Target = codec.L1Withdrawal{RecipientL1: types.TokenContract, Asset: asset, Amount: amount}
		default:
			m.Target = codec.L1Withdrawal{RecipientL1: types.Address{0, 0x55}, Asset: asset, Amount: amount}
		}
		out = append(out, m)
	}
	return out
}

func (w *subWorld) root(d uint32, k int) types.Hash {
	if k == 0 {
		return types.ZeroHash
	}
	return hashOf(1, uint64(d), uint64(k))
}

func (w *subWorld) batchOf(d uint32, id uint64, from, to int) *worldBatch {
	key := [4]uint64{uint64(d), id, uint64(from), uint64(to)}
	if b := w.built[key]; b != nil {
		return b
	}
	b := &worldBatch{from: from, to: to}
	c := commitmentFor(d, w.kp.Address, id, seqOf(d, to-1))
	c.FirstInputSeq = seqOf(d, from)
	c.PreStateRoot, c.PostStateRoot = w.root(d, from), w.root(d, to)
	c.ReceiptRoot = hashOf(2, uint64(d), id, uint64(from), uint64(to))
	c.DAHash = hashOf(3, uint64(d), uint64(from), uint64(to))
	var leaves [][]byte
	sums := map[codec.AssetID]*big.Int{}
	for k := from; k < to; k++ {
		for _, m := range w.messages(d, k) {
			enc, err := m.Encode()
			if err != nil {
				w.t.Fatal(err)
			}
			leaves = append(leaves, enc)
			asset, amount, _ := handOffAmount(m)
			if sums[asset] == nil {
				sums[asset] = new(big.Int)
			}
			sums[asset].Add(sums[asset], new(big.Int).SetBytes(amount[:]))
			b.ids = append(b.ids, codec.OutboxID(d, id, m.InputIndex, m.OutboxIndex))
			l, isW := m.Target.(codec.L1Withdrawal)
			b.relay = append(b.relay, amount != (codec.U256{}) && !(isW && types.IsEmbeddedAddress(l.RecipientL1)))
			b.burn = append(b.burn, !isW)
		}
	}
	c.OutboxRoot = codec.MerkleRoot(leaves)
	for i, p := range codec.MerkleProofs(leaves) {
		b.ws = append(b.ws, batch.Withdrawal{Message: leaves[i], Proof: p})
	}
	var assets []codec.AssetID
	for a := range sums {
		if sums[a].Sign() > 0 {
			assets = append(assets, a)
		}
	}
	sort.Slice(assets, func(i, j int) bool { return assets[i][31] < assets[j][31] })
	for _, a := range assets {
		e := codec.AssetFlowEntry{Asset: a}
		sums[a].FillBytes(e.WithdrawalDebit[:])
		c.AssetFlowSummary = append(c.AssetFlowSummary, e)
	}
	// A commitment as the wire gives it back.
	enc, err := c.Encode()
	if err != nil {
		w.t.Fatal(err)
	}
	if b.c, err = codec.DecodeBatchCommitment(enc); err != nil {
		w.t.Fatal(err)
	}
	w.built[key] = b
	return b
}

// l1Domain is Settlement's state of a domain after one momentum. Its maps
// and slices are never written after the momentum is made.
type l1Domain struct {
	entries  []*definition.BatchEntry
	batches  []*worldBatch
	consumed int
	inputs   int
	backlog  uint64
	pause    definition.PauseState
	done     map[types.Hash]bool
	mine     map[types.Hash]bool // those of done the executor registered
	queue    uint64
}

type l1State struct {
	domains map[uint32]l1Domain
	pause   definition.PauseState
	members map[string]definition.ExecutorSetMember
}

func (s l1State) clone() l1State {
	out := l1State{domains: map[uint32]l1Domain{}, pause: s.pause, members: map[string]definition.ExecutorSetMember{}}
	for d, x := range s.domains {
		out.domains[d] = x
	}
	for n, m := range s.members {
		out.members[n] = m
	}
	return out
}

// l1Momentum is a momentum with the blocks of the executor's account and
// the receives of its sends.
type l1Momentum struct {
	m        *nom.Momentum
	blocks   []*nom.AccountBlock
	receives []types.Hash
	st       l1State
}

type sendInfo struct {
	rec    string // what it carries
	why    string // Settlement's answer
	height uint64
}

// subWorld is an L1, its node and one executor process with a worker for
// each domain.
type subWorld struct {
	t       *testing.T
	seed    int64
	r       *rand.Rand
	kp      *wallet.KeyPair
	domains []uint32
	built   map[[4]uint64]*worldBatch

	chain    []*l1Momentum // chain[h-1] is momentum h
	pool     []*nom.AccountBlock
	fused    uint64 // the address's plasma
	priced   bool   // dynamic plasma
	steep    bool   // the fusion price stays where it is in the end
	level    bool   // no node lags
	salt     uint64
	inputCap int // inputs each domain gets in all

	lag      int                          // how many momenta a node behind the endpoint is behind
	behind   int                          // how many the node that answers this call is
	mixed    bool                         // each call can reach another node
	poolSeen int                          // how many later blocks such a node has in its pool
	oldCopy  bool                         // it pools the first version of a replaced block
	replaced map[uint64]*nom.AccountBlock // the first version of each height
	errs     int                          // percent of calls that fail
	quiet    bool

	dir   string
	clock worldClock
	sup   *Supervisor
	lg    *crashLog
	work  map[uint32]*modelWorker

	counts   map[string]int
	again    string // what has to be logged next, after a receive was read again
	sends    map[types.Hash]*sendInfo
	trace    []string
	logLimit int64
	crash    int // calls until the process dies; 0 for never
}

var errWorldAway = errors.New("the node is away")

type worldCrash struct{}

// worldClock is the time of a world, which the supervisor's goroutines
// read while the test moves it on.
type worldClock struct {
	mu sync.Mutex
	at time.Time
}

func (c *worldClock) now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.at
}

func (c *worldClock) add(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.at = c.at.Add(d)
}

func (w *subWorld) chance(p int) bool { return w.r.Intn(100) < p }

func (w *subWorld) logf(format string, args ...any) {
	w.trace = append(w.trace, fmt.Sprintf("[%d] ", len(w.chain))+fmt.Sprintf(format, args...))
}

// Write takes the supervisor's log.
func (w *subWorld) Write(b []byte) (int, error) {
	if w.again != "" && !strings.Contains(string(b), w.again) {
		w.fail("a receive counts a second time: %s, want %q", b, w.again)
	}
	w.again = ""
	w.trace = append(w.trace, fmt.Sprintf("[%d]    %s", len(w.chain), strings.TrimSpace(string(b))))
	return len(b), nil
}

func (w *subWorld) fail(format string, args ...any) {
	w.t.Helper()
	n := max(0, len(w.trace)-90)
	if f := os.Getenv("SUB_TRACE"); f != "" {
		_ = os.WriteFile(f, []byte(strings.Join(w.trace, "\n")), 0o600)
	}
	w.t.Fatalf("world %d: %s\n%s", w.seed, fmt.Sprintf(format, args...), strings.Join(w.trace[n:], "\n"))
}

// tickCrash kills the process when its time has come.
func (w *subWorld) tickCrash() {
	if w.crash > 0 {
		if w.crash--; w.crash == 0 {
			panic(worldCrash{})
		}
	}
}

func (w *subWorld) away() error {
	w.tickCrash()
	w.behind = w.lag
	if w.mixed && w.chance(50) {
		w.behind = 0
	}
	if w.chance(w.errs) {
		return errWorldAway
	}
	return nil
}

// --- the node ---

func (w *subWorld) top() uint64 { return uint64(max(1, len(w.chain)-w.behind)) }

func (w *subWorld) at(h uint64) *l1Momentum { return w.chain[h-1] }

// account is the executor's account chain up to momentum h.
func (w *subWorld) account(h uint64) (out []*nom.AccountBlock) {
	for _, m := range w.chain[:h] {
		out = append(out, m.blocks...)
	}
	return out
}

// pooled is what the answering node holds above its stable account chain.
func (w *subWorld) pooled() []*nom.AccountBlock {
	if w.behind == 0 {
		return w.pool
	}
	all := append(append([]*nom.AccountBlock{}, w.account(uint64(len(w.chain)))...), w.pool...)
	have := len(w.account(w.top()))
	if have < len(all) && w.oldCopy {
		// It refused the replacement and still pools what it was for.
		if b := w.replaced[all[have].Height]; b != nil && b.PreviousHash == all[have].PreviousHash {
			return []*nom.AccountBlock{b}
		}
	}
	return all[have:min(len(all), have+w.poolSeen)]
}

func (w *subWorld) FrontierMomentum() (*nom.Momentum, error) {
	if err := w.away(); err != nil {
		return nil, err
	}
	return w.at(w.top()).m, nil
}

func (w *subWorld) FrontierAccountBlock(types.Address) (*nom.AccountBlock, error) {
	if err := w.away(); err != nil {
		return nil, err
	}
	if p := w.pooled(); len(p) > 0 {
		return p[len(p)-1], nil
	}
	if a := w.account(w.top()); len(a) > 0 {
		return a[len(a)-1], nil
	}
	return nil, nil
}

func (w *subWorld) AccountBlockAtHeight(_ types.Address, height uint64) (*nom.AccountBlock, error) {
	if err := w.away(); err != nil {
		return nil, err
	}
	for _, b := range append(w.account(w.top()), w.pooled()...) {
		if b.Height == height {
			return b, nil
		}
	}
	return nil, nil
}

func basePlasma(data []byte) uint64 { return 50000 + uint64(len(data)) }

func (w *subWorld) RequiredPlasma(_, _ types.Address, data []byte) (znnd.PlasmaRequirement, error) {
	if err := w.away(); err != nil {
		return znnd.PlasmaRequirement{}, err
	}
	free := w.fused
	for _, b := range w.pooled() {
		free -= min(free, b.FusedPlasma)
	}
	return znnd.PlasmaRequirement{AvailablePlasma: free, BasePlasma: basePlasma(data)}, nil
}

func (w *subWorld) SendStatus(hash types.Hash) (znnd.SendStatus, error) {
	if err := w.away(); err != nil {
		return znnd.SendStatus{}, err
	}
	var s znnd.SendStatus
	for h := uint64(1); h <= w.top(); h++ {
		m := w.at(h)
		for _, b := range m.blocks {
			if b.Hash == hash {
				s.Block = b
			}
		}
		for _, x := range m.receives {
			if x == hash {
				s.Received, s.ReceiveHeight = true, h
			}
		}
	}
	return s, nil
}

func (w *subWorld) price(h uint64) uint64 { return w.at(h).m.NextFusionPrice }

func (w *subWorld) pays(b *nom.AccountBlock) bool {
	return !w.priced || b.FusedPlasma*dp.PriceScaleFactor >= basePlasma(b.Data)*w.price(uint64(len(w.chain)))
}

func (w *subWorld) canonical(b *nom.AccountBlock) bool {
	h := b.MomentumAcknowledged.Height
	return h > 0 && h <= uint64(len(w.chain)) && w.at(h).m.Hash == b.MomentumAcknowledged.Hash
}

// insert puts b into the pool as go-zenon's account pool does.
func (w *subWorld) insert(b *nom.AccountBlock) error {
	stable := w.account(uint64(len(w.chain)))
	all := append(append([]*nom.AccountBlock{}, stable...), w.pool...)
	prev := &nom.AccountBlock{}
	i := int(b.Height) - 1
	if i < len(stable) {
		if all[i].Hash == b.Hash {
			return nil
		}
		return errors.New("older than the stable account chain")
	}
	if i > len(all) {
		return errors.New("missing previous")
	}
	if i > 0 {
		prev = all[i-1]
	}
	if b.PreviousHash != prev.Hash {
		return errors.New("previous mismatch")
	}
	if i < len(all) && all[i].Hash == b.Hash {
		return nil
	}
	if !w.canonical(b) || b.MomentumAcknowledged.Height < prev.MomentumAcknowledged.Height {
		return errors.New("the acknowledged momentum does not fit")
	}
	var used uint64
	for _, p := range all[len(stable):i] {
		used += p.FusedPlasma
	}
	if used+b.FusedPlasma > w.fused {
		return errors.New("not enough plasma")
	}
	if i < len(all) {
		old := all[i]
		mine, its := b.FusedPlasma*basePlasma(old.Data), old.FusedPlasma*basePlasma(b.Data)
		if mine < its || mine == its && strings.Compare(b.Hash.String(), old.Hash.String()) >= 0 {
			return errors.New("the pooled block has priority")
		}
		if w.replaced == nil {
			w.replaced = map[uint64]*nom.AccountBlock{}
		}
		w.replaced[b.Height] = old
	}
	w.pool = append(append([]*nom.AccountBlock{}, all[len(stable):i]...), b)
	return nil
}

func (w *subWorld) PublishRawTransaction(b *nom.AccountBlock) error {
	w.tickCrash()
	if b.ComputeHash() != b.Hash {
		w.fail("published a block with a wrong hash")
	}
	if w.chance(w.errs) && w.chance(50) {
		return errWorldAway // it never got there
	}
	w.sends[b.Hash] = &sendInfo{rec: w.describe(b.Data), height: b.Height}
	if last, ok := w.lg.Last(); !ok || last.Hash != b.Hash {
		w.fail("published %s before it was recorded", w.sends[b.Hash].rec)
	}
	w.entitled(b)
	err := w.insert(b)
	w.logf("publish %s height %d: %v", w.sends[b.Hash].rec, b.Height, err)
	if err != nil {
		w.counts["publish refused: "+err.Error()]++
		return err
	}
	w.tickCrash()
	if w.chance(w.errs) {
		return errWorldAway // but it did
	}
	return nil
}

// entitled fails when the executor sends what the confirmed height, which
// it has just read, does not allow. A replacement of a send is not asked:
// its state may have changed since.
func (w *subWorld) entitled(b *nom.AccountBlock) {
	m, err := definition.ABISettlement.MethodById(b.Data)
	if err != nil {
		w.fail("published %x: %v", b.Data[:4], err)
	}
	batch := m.Name == definition.SettlementSubmitBatchMethodName
	l := laneWithdrawal
	if batch {
		l = laneBatch
	}
	if w.sup.sub.pending[l] != nil || w.lag > 0 {
		return
	}
	h := w.top() - worldDepth
	s := w.at(h).st
	var d uint32
	for _, x := range w.domains {
		if strings.Contains(w.sends[b.Hash].rec, fmt.Sprintf(" %d/", x)) {
			d = x
		}
	}
	why := ""
	switch x := s.domains[d]; {
	case batch && (s.pause.InForce(definition.PauseScopeSubmit, h) || x.pause.InForce(definition.PauseScopeSubmit, h)):
		why = "submissions are paused"
	case batch && s.members[worldMe].Status != definition.ExecutorStatusActive:
		why = "the member is not active"
	case batch && s.primary(d, h) != worldMe && !s.fallback(d, h):
		why = "it is another member's turn"
	case !batch && (s.pause.InForce(definition.PauseScopeRelay, h) || d > 0 && x.pause.InForce(definition.PauseScopeRelay, h)):
		why = "relays are paused"
	}
	if why != "" {
		w.fail("%s is sent although at the confirmed height %d %s", w.sends[b.Hash].rec, h, why)
	}
}

func (w *subWorld) describe(data []byte) string {
	m, err := definition.ABISettlement.MethodById(data)
	if err != nil {
		return err.Error()
	}
	switch m.Name {
	case definition.SettlementSubmitBatchMethodName:
		var p struct{ Commitment []byte }
		_ = definition.ABISettlement.UnpackMethod(&p, m.Name, data)
		c, _ := codec.DecodeBatchCommitment(p.Commitment)
		return fmt.Sprintf("submit %d/%d %d-%d", c.DomainID, c.BatchID, c.FirstInputSeq, c.LastInputSeq)
	case definition.SettlementRelayMessageMethodName:
		p := w.unpackRelay(data)
		return fmt.Sprintf("relay %d/%d", p.DomainId, p.BatchId)
	}
	return m.Name
}

type relayParam struct {
	DomainId       uint32
	BatchId        uint64
	Message        []byte
	InclusionProof []byte
}

func (w *subWorld) unpackRelay(data []byte) (p relayParam) {
	if err := definition.ABISettlement.UnpackMethod(&p, definition.SettlementRelayMessageMethodName, data); err != nil {
		w.t.Fatal(err)
	}
	return p
}

// --- Settlement ---

func (s l1State) memberSet() (set []*definition.ExecutorSetMember) {
	for _, n := range []string{worldMe, worldOther} {
		if m, ok := s.members[n]; ok {
			set = append(set, &m)
		}
	}
	return set
}

// primary is primary(d, epoch) over the active members.
func (s l1State) primary(d uint32, h uint64) string {
	epoch := h / worldEpoch
	var active, eligible []*definition.ExecutorSetMember
	for _, m := range s.memberSet() {
		if m.Status != definition.ExecutorStatusActive {
			continue
		}
		active = append(active, m)
		if !m.IsTimedOut(epoch) {
			eligible = append(eligible, m)
		}
	}
	if len(eligible) == 0 {
		eligible = active
	}
	if len(eligible) == 0 {
		return ""
	}
	return eligible[(epoch+uint64(d))%uint64(len(eligible))].PillarName
}

func (s l1State) fallback(d uint32, h uint64) bool {
	x := s.domains[d]
	since := definition.BacklogSince(&definition.DomainRecord{BacklogSinceHeight: x.backlog}, &s.pause, &x.pause, h)
	return since != 0 && h >= since && h-since >= worldFallback
}

// submit accepts batch c of pillar at height h, or says why not.
func (w *subWorld) submit(s *l1State, h uint64, pillar string, c codec.BatchCommitment) string {
	x := s.domains[c.DomainID]
	if s.pause.InForce(definition.PauseScopeSubmit, h) || x.pause.InForce(definition.PauseScopeSubmit, h) {
		return "paused"
	}
	m, ok := s.members[pillar]
	if !ok || m.Status != definition.ExecutorStatusActive {
		return "not a member"
	}
	if p := s.primary(c.DomainID, h); p != pillar {
		if !s.fallback(c.DomainID, h) {
			return "not the primary"
		}
		if p != "" && h%worldEpoch >= worldFallback {
			o := s.members[p]
			o.TimedOut, o.TimedOutEpoch = true, h/worldEpoch
			s.members[p] = o
		}
	}
	switch {
	case c.BatchID != uint64(len(x.entries)):
		if c.BatchID < uint64(len(x.entries)) {
			if pillar == worldMe && x.entries[c.BatchID].ExecutorPillar == worldMe {
				return "a copy of an accepted one"
			}
			return "accepted already"
		}
		return "above the next batch"
	case c.PreStateRoot != w.root(c.DomainID, x.consumed) || c.FirstInputSeq != seqOf(c.DomainID, x.consumed):
		return "does not extend the last batch"
	}
	to := x.consumed
	for to < x.inputs && seqOf(c.DomainID, to) <= c.LastInputSeq {
		to++
	}
	if to == x.consumed || seqOf(c.DomainID, to-1) != c.LastInputSeq {
		return "inputs not received"
	}
	b := w.batchOf(c.DomainID, c.BatchID, x.consumed, to)
	e := entryFor(w.t, c)
	e.ExecutorPillar, e.SubmittedAtHeight, e.FinalizeAtHeight = pillar, h, h+worldFinality
	x.entries = append(x.entries[:len(x.entries):len(x.entries)], e)
	x.batches = append(x.batches[:len(x.batches):len(x.batches)], b)
	x.consumed = to
	x.backlog = 0
	if x.inputs > to {
		x.backlog = h
	}
	s.domains[c.DomainID] = x
	m = s.members[pillar]
	m.TimedOut = false
	s.members[pillar] = m
	return "accepted"
}

func (w *subWorld) relay(s *l1State, h uint64, d uint32, id uint64, i int) string {
	x := s.domains[d]
	switch {
	case s.pause.InForce(definition.PauseScopeRelay, h) || x.pause.InForce(definition.PauseScopeRelay, h):
		return "paused"
	case id >= uint64(len(x.entries)) || h < x.entries[id].FinalizeAtHeight:
		return "not final"
	case !x.batches[id].relay[i]:
		return "not relayable"
	case x.done[x.batches[id].ids[i]]:
		return "registered already"
	}
	done := map[types.Hash]bool{x.batches[id].ids[i]: true}
	for k := range x.done {
		done[k] = true
	}
	x.done = done
	if !x.batches[id].burn[i] {
		x.queue++
	}
	s.domains[d] = x
	return "registered"
}

// receive runs Settlement's receive of a send of the executor.
func (w *subWorld) receive(s *l1State, h uint64, b *nom.AccountBlock) string {
	m, err := definition.ABISettlement.MethodById(b.Data)
	if err != nil {
		w.t.Fatal(err)
	}
	switch m.Name {
	case definition.SettlementSubmitBatchMethodName:
		var p struct{ Commitment []byte }
		if err := definition.ABISettlement.UnpackMethod(&p, m.Name, b.Data); err != nil {
			w.t.Fatal(err)
		}
		c, err := codec.DecodeBatchCommitment(p.Commitment)
		if err != nil {
			w.t.Fatal(err)
		}
		return "submit: " + w.submit(s, h, worldMe, c)
	case definition.SettlementRelayMessageMethodName:
		p := w.unpackRelay(b.Data)
		x := s.domains[p.DomainId]
		if p.BatchId < uint64(len(x.batches)) {
			bt := x.batches[p.BatchId]
			for i := range bt.ws {
				if string(bt.ws[i].Message) == string(p.Message) && string(bt.ws[i].Proof) == string(p.InclusionProof) {
					why := w.relay(s, h, p.DomainId, p.BatchId, i)
					switch y := s.domains[p.DomainId]; {
					case why == "registered":
						mine := map[types.Hash]bool{bt.ids[i]: true}
						for k := range y.mine {
							mine[k] = true
						}
						y.mine = mine
						s.domains[p.DomainId] = y
					case why == "registered already" && y.mine[bt.ids[i]]:
						why = "a copy of a registered one"
					}
					return "relay: " + why
				}
			}
		}
		return "relay: not a message of the batch"
	case definition.SettlementReleaseWithdrawalsMethodName:
		var d uint32
		if err := definition.ABISettlement.UnpackMethod(&d, m.Name, b.Data); err != nil {
			w.t.Fatal(err)
		}
		x := s.domains[d]
		if s.pause.InForce(definition.PauseScopeRelay, h) || x.pause.InForce(definition.PauseScopeRelay, h) {
			return "release: paused"
		}
		if x.queue == 0 {
			return "release: empty queue"
		}
		x.queue -= min(x.queue, constants.MaxWithdrawalsPerUpdate)
		s.domains[d] = x
		return "release: paid"
	}
	w.t.Fatalf("method %s", m.Name)
	return ""
}

// momentum makes the next one.
func (w *subWorld) momentum() {
	h := uint64(len(w.chain)) + 1
	prev := w.at(h - 1)
	n := &l1Momentum{st: prev.st.clone()}
	w.salt++
	n.m = &nom.Momentum{Version: 1, ChainIdentifier: 3, Height: h, PreviousHash: prev.m.Hash, Hash: hashOf(4, w.salt, h), NextFusionPrice: prev.m.NextFusionPrice}
	if w.priced {
		n.m.Version = nom.DynamicPlasmaMomentumVersion
		one, p := int64(dp.PriceScaleFactor), int64(n.m.NextFusionPrice)
		if w.quiet {
			if !w.steep {
				p = p * 9 / 10
			}
		} else {
			p += p * int64(w.r.Intn(41)-20) / 100
		}
		n.m.NextFusionPrice = uint64(max(one, min(p, 3*one)))
	}
	// Sends of the pool, in order.
	for len(w.pool) > 0 && w.pays(w.pool[0]) && (w.quiet || w.chance(80)) {
		n.blocks = append(n.blocks, w.pool[0])
		w.pool = w.pool[1:]
	}
	frontier := h - 1
	// Settlement receives what earlier momenta hold.
	got := map[types.Hash]bool{}
	for _, m := range w.chain {
		for _, x := range m.receives {
			got[x] = true
		}
	}
	w.others(n, frontier)
	for _, b := range w.account(frontier) {
		if got[b.Hash] {
			continue
		}
		if !w.quiet && w.chance(15) {
			break
		}
		why := w.receive(&n.st, frontier, b)
		n.receives = append(n.receives, b.Hash)
		w.sends[b.Hash].why = why
		w.logf("momentum %d receives %s (%s): %s", h, w.sends[b.Hash].rec, b.Hash.String()[:8], why)
		switch why {
		case "submit: above the next batch", "submit: does not extend the last batch", "submit: inputs not received",
			"relay: not final", "relay: not relayable", "relay: not a message of the batch":
			w.fail("a send that no executor may make: %s: %s", w.sends[b.Hash].rec, why)
		case "submit: a copy of an accepted one", "relay: a copy of a registered one":
			// Only a node that lags can make it forget a send.
			if w.level {
				w.fail("%s: %s", w.sends[b.Hash].rec, why)
			}
		}
	}
	w.others(n, frontier)
	// Inputs, pauses and members.
	for _, d := range w.domains {
		x := n.st.domains[d]
		if x.inputs < w.inputCap && w.chance(35) {
			if x.inputs == x.consumed {
				x.backlog = frontier
			}
			x.inputs = min(w.inputCap, x.inputs+1+w.r.Intn(4))
			n.st.domains[d] = x
		}
	}
	w.admin(n, frontier)
	w.chain = append(w.chain, n)
	// A pooled block that no longer pays stays until it is replaced.
}

// admin sets and lifts pauses and changes the executor's standing.
func (w *subWorld) admin(n *l1Momentum, h uint64) {
	flip := func(p *definition.PauseState, name string) {
		for _, scope := range []uint8{definition.PauseScopeSubmit, definition.PauseScopeRelay} {
			on := p.InForce(scope, h)
			if on && !w.quiet && !w.chance(12) || !on && (w.quiet || !w.chance(1)) {
				continue
			}
			if scope == definition.PauseScopeSubmit {
				p.SubmitPaused, p.SubmitHeight = !on, h
			} else {
				p.RelayPaused, p.RelayHeight = !on, h
			}
			w.logf("%s pause %d: %v", name, scope, !on)
		}
	}
	flip(&n.st.pause, "global")
	for _, d := range w.domains {
		x := n.st.domains[d]
		flip(&x.pause, fmt.Sprintf("domain %d", d))
		n.st.domains[d] = x
	}
	m := n.st.members[worldMe]
	if m.Status == definition.ExecutorStatusActive {
		if !w.quiet && w.r.Intn(400) == 0 {
			m.Status++
			w.logf("the member is not active")
		}
	} else if w.quiet || w.chance(15) {
		m.Status = definition.ExecutorStatusActive
	}
	n.st.members[worldMe] = m
}

// others is what the other member and strangers have Settlement receive.
func (w *subWorld) others(n *l1Momentum, h uint64) {
	if w.r.Intn(100) < 25 && !w.quiet {
		for _, d := range w.domains {
			x := n.st.domains[d]
			if _, ok := n.st.members[worldOther]; ok && x.consumed < x.inputs && w.chance(50) {
				to := min(x.inputs, x.consumed+1+w.r.Intn(5))
				why := w.submit(&n.st, h, worldOther, w.batchOf(d, uint64(len(x.entries)), x.consumed, to).c)
				if why == "accepted" {
					w.counts["batches of the other member"]++
					w.logf("the other member's batch %d/%d over %d-%d", d, len(x.entries), x.consumed, to)
				}
			}
		}
	}
	for _, d := range w.domains {
		if w.quiet || !w.chance(12) {
			continue
		}
		x := n.st.domains[d]
		for id, b := range x.batches {
			for i := range b.ids {
				if b.relay[i] && !x.done[b.ids[i]] && w.chance(20) {
					if w.relay(&n.st, h, d, uint64(id), i) == "registered" {
						w.counts["withdrawals registered by others"]++
						x = n.st.domains[d]
					}
				}
			}
		}
	}
}

// reorg replaces the last k momenta.
func (w *subWorld) reorg(k int) {
	var gone []*nom.AccountBlock
	top := len(w.chain)
	for range k {
		m := w.chain[len(w.chain)-1]
		w.chain = w.chain[:len(w.chain)-1]
		gone = append(append([]*nom.AccountBlock{}, m.blocks...), gone...)
		if len(m.blocks) > 0 {
			// Its account's pooled blocks go with it.
			gone = append(gone, w.pool...)
			w.pool = nil
		}
		for i, b := range w.pool {
			if b.MomentumAcknowledged.Height >= m.m.Height {
				w.pool = w.pool[:i]
				break
			}
		}
	}
	w.logf("a reorg of %d momenta drops %d sends", k, len(gone))
	w.counts["reorgs"]++
	for len(w.chain) < top+1 {
		if w.chance(60) {
			for _, b := range gone { // another node still has them
				_ = w.insert(b)
			}
		}
		w.momentum()
	}
}

// --- reads of Settlement at the confirmed height ---

func (w *subWorld) view() (uint64, *l1State, error) {
	if err := w.away(); err != nil {
		return 0, nil, err
	}
	top := w.top()
	if top <= worldDepth {
		return 0, nil, errors.New("nothing is confirmed")
	}
	return top - worldDepth, &w.at(top - worldDepth).st, nil
}

func (w *subWorld) Tip(d uint32) (settlement.Tip, error) {
	h, s, err := w.view()
	if err != nil {
		return settlement.Tip{}, err
	}
	x := s.domains[d]
	t := settlement.Tip{Height: h, NextBatchID: uint64(len(x.entries)), HaveInput: x.consumed < x.inputs}
	if t.HaveInput {
		t.FirstInput = seqOf(d, x.consumed)
	}
	if len(x.entries) > 0 {
		t.Prev = x.entries[len(x.entries)-1]
	}
	return t, nil
}

func (w *subWorld) Settled(d uint32) (settlement.Settled, error) {
	h, s, err := w.view()
	if err != nil {
		return settlement.Settled{}, err
	}
	out := settlement.Settled{NextBatchID: uint64(len(s.domains[d].entries))}
	for _, e := range s.domains[d].entries {
		if e.IsFinalized(h) {
			out.HaveAnchor, out.Anchor = true, recovery.Anchor{PostStateRoot: e.PostStateRoot, LastInputSeq: e.LastInputSeq}
		}
	}
	return out, nil
}

func (w *subWorld) NextBatchID(d uint32) (uint64, error) {
	_, s, err := w.view()
	if err != nil {
		return 0, err
	}
	return uint64(len(s.domains[d].entries)), nil
}

func (w *subWorld) AcceptedEntry(d uint32, id uint64) (*definition.BatchEntry, error) {
	// serve can call this one on a goroutine of its own, where the process
	// cannot be made to die.
	crash := w.crash
	w.crash = 0
	_, s, err := w.view()
	w.crash = crash
	if err != nil {
		return nil, err
	}
	if x := s.domains[d]; id < uint64(len(x.entries)) {
		return x.entries[id], nil
	}
	return nil, fmt.Errorf("batch %d is not below nextBatchId", id)
}

func (w *subWorld) AcceptedEntries(d uint32, from uint64, n int) (settlement.Accepted, error) {
	h, s, err := w.view()
	if err != nil {
		return settlement.Accepted{}, err
	}
	x := s.domains[d]
	out := settlement.Accepted{Height: h, NextBatchID: uint64(len(x.entries))}
	for id := from; id < out.NextBatchID && id < from+uint64(n); id++ {
		out.Entries = append(out.Entries, x.entries[id])
	}
	return out, nil
}

func (w *subWorld) Gates(d uint32, pillar string, executor types.Address) (settlement.Gates, error) {
	h, s, err := w.view()
	if err != nil {
		return settlement.Gates{}, err
	}
	x := s.domains[d]
	g := settlement.Gates{Height: h, GlobalPause: s.pause.InForce(definition.PauseScopeSubmit, h), DomainPause: x.pause.InForce(definition.PauseScopeSubmit, h), PillarActive: true, FallbackDelay: worldFallback}
	if m, ok := s.members[pillar]; ok {
		g.Member, g.Holder = &m, pillar
	}
	g.Primary = s.primary(d, h)
	if g.Primary != pillar {
		g.FallbackOpen = s.fallback(d, h)
	}
	return g, nil
}

func (w *subWorld) Relay(d uint32, q *settlement.RelayQuery) (settlement.RelayState, error) {
	h, s, err := w.view()
	if err != nil {
		return settlement.RelayState{}, err
	}
	x := s.domains[d]
	rs := settlement.RelayState{Height: h, Paused: s.pause.InForce(definition.PauseScopeRelay, h) || x.pause.InForce(definition.PauseScopeRelay, h),
		PauseEnd: max(s.pause.EndHeight(definition.PauseScopeRelay), x.pause.EndHeight(definition.PauseScopeRelay)), QueueLen: x.queue}
	if q == nil {
		return rs, nil
	}
	if q.BatchID < uint64(len(x.entries)) {
		rs.Entry = x.entries[q.BatchID]
	}
	for _, id := range q.IDs {
		if !x.done[id] {
			break
		}
		rs.Processed++
	}
	return rs, nil
}

func (w *subWorld) Domain(uint32) (settlement.DomainAt, error) {
	return settlement.DomainAt{Height: 1, Record: phase1Record()}, nil
}

func (w *subWorld) FrontierHeight() (uint64, error) {
	if err := w.away(); err != nil {
		return 0, err
	}
	return w.top(), nil
}

func (w *subWorld) DetailedMomentumsByHeight(uint64, uint64) ([]*nom.DetailedMomentum, error) {
	return nil, errWorldAway
}

// --- the process ---

// crashLog is the submission log of a process that can die at any write.
// It also checks that a send with no outcome gives way only to a
// replacement of itself, and that a receive that gave its outcome does not
// count again.
type crashLog struct {
	*fileLog
	w    *subWorld
	read map[string]bool // the account heights and data whose receive this process read
}

func (l *crashLog) Sent(r SendRecord) error {
	for _, o := range l.fileLog.Unresolved() {
		if lane(o) == lane(r) && (o.Height != r.Height || o.DataHash != r.DataHash) {
			l.w.fail("%s at height %d is recorded while %s at height %d has no outcome", sendLabel(r), r.Height, sendLabel(o), o.Height)
		}
	}
	l.w.tickCrash()
	err := l.fileLog.Sent(r)
	l.w.tickCrash()
	return err
}

func (l *crashLog) Resolved(r SendRecord) error {
	l.w.counts["outcome "+string(r.Outcome)]++
	switch r.Outcome {
	case OutcomeDropped, OutcomeSuperseded, OutcomeAbandoned:
	default:
		key := fmt.Sprint(r.Height, r.DataHash)
		if l.read[key] {
			l.w.again = fmt.Sprintf("send %s finished %s before", r.Hash, r.Outcome)
			l.w.counts["receives read again"]++
		}
		l.read[key] = true
	}
	l.w.tickCrash()
	err := l.fileLog.Resolved(r)
	l.w.tickCrash()
	return err
}

// boot starts the process, as Run does.
func (w *subWorld) boot() {
	var ws []WorkerConfig
	for _, d := range w.domains {
		ws = append(ws, workerConfig(d, 1<<30, 1))
	}
	cfg := supervisorConfig(w.dir, ws...)
	cfg.ExecutorAddress, cfg.ConfirmationDepth, cfg.PillarName, cfg.ZnndEndpoint, cfg.MaxPendingBatches = w.kp.Address, worldDepth, worldMe, "http://node.test", 6
	w.sup = New(cfg, w.kp, Sources{Momenta: w, Anchors: w, Node: w}, Policy{BackoffMin: 5 * time.Second, BackoffMax: 60 * time.Second})
	supDir := filepath.Join(w.dir, "supervisor")
	if err := os.MkdirAll(supDir, 0o700); err != nil {
		w.t.Fatal(err)
	}
	lg, err := openSendLog(filepath.Join(supDir, "submissions.jsonl"))
	if err != nil {
		w.fail("the submission log: %v", err)
	}
	lg.limit = w.logLimit
	w.lg = &crashLog{lg, w, make(map[string]bool)}
	w.again = ""
	w.sup.sub.now = w.clock.now
	w.sup.sub.resume(w.lg, lg.accepted, lg.unreadable)
	for _, sl := range w.sup.slots {
		store, err := openWithdrawalStore(filepath.Join(supDir, "withdrawals", strconv.Itoa(int(sl.w.DomainID))), sl.w.DomainID)
		if err != nil {
			w.fail("the withdrawal store: %v", err)
		}
		sl.st.withdrawals = store
		sl.st.now = w.clock.now
		sl.st.hold = func(time.Duration) {}
		// This schedule reads the real clock.
		sl.st.verify = verifyRetry{}
	}
	for _, d := range w.domains {
		w.work[d].stop()
		w.work[d].sl = nil
	}
	for i, d := range w.domains {
		w.work[d].sl = w.sup.slots[i]
	}
}

// guarded runs f in the process and starts a new one when it dies.
func (w *subWorld) guarded(f func()) {
	died := false
	func() {
		defer func() {
			if p := recover(); p != nil {
				if _, ok := p.(worldCrash); !ok {
					panic(p)
				}
				died = true
			}
		}()
		f()
	}()
	if died {
		w.counts["crashes"]++
		w.logf("the process dies")
		_ = w.lg.Close()
		if w.chance(30) {
			// The last write may be cut short.
			f, err := os.OpenFile(filepath.Join(w.dir, "supervisor", "submissions.jsonl"), os.O_WRONLY|os.O_APPEND, 0)
			if err != nil {
				w.t.Fatal(err)
			}
			_, _ = f.WriteString(`{"version":2,"domainId":1,"meth`)
			_ = f.Close()
			w.counts["torn log lines"]++
		}
		w.boot()
	}
}

// --- workers ---

// modelWorker reports to the supervisor what runtime's loop does.
type modelWorker struct {
	w  *subWorld
	d  uint32
	sl *slot

	// On disk: its batches from id 0, and the lowest id of a re-cut it has
	// not reported.
	own   []*worldBatch
	recut int // -1 for none

	// Of the run.
	conn    net.Conn
	client  *ipc.Client
	done    chan error
	checked int
	next    uint64 // the highest nextBatchId it read
	seenAt  uint64
	backoff time.Time
	starts  int
}

func (m *modelWorker) stop() {
	if m.conn == nil {
		return
	}
	_ = m.conn.Close()
	err := <-m.done
	m.conn = nil
	if err != nil {
		m.w.fail("domain %d: serve: %v", m.d, err)
	}
}

func (m *modelWorker) report(cs []*worldBatch) (out []codec.BatchCommitment, ws func(codec.BatchCommitment) ([]batch.Withdrawal, error)) {
	by := map[uint64]*worldBatch{}
	for _, b := range cs {
		out = append(out, b.c)
		by[b.c.BatchID] = b
	}
	return out, func(c codec.BatchCommitment) ([]batch.Withdrawal, error) { return by[c.BatchID].ws, nil }
}

func (m *modelWorker) start() bool {
	a, b := net.Pipe()
	m.conn, m.client, m.done = a, ipc.NewClient(a, nil), make(chan error, 1)
	m.starts++
	go func() {
		err := func() (err error) {
			defer func() {
				if p := recover(); p != nil {
					if _, ok := p.(worldCrash); !ok {
						panic(p)
					}
					err = nil
					m.w.crash = -1 // the main goroutine ends the process
				}
			}()
			if err := ipc.WriteMessage(b, m.w.sup.startConfig(m.sl, types.ZeroHash)); err != nil {
				return fmt.Errorf("the config frame: %w", err)
			}
			return serve(b, m.sl.w, m.w.kp.Address, m.w.sup.src, m.sl.st)
		}()
		_ = b.Close()
		m.done <- err
	}()
	if _, err := m.client.ReadConfig(); err != nil {
		m.w.fail("worker %d: its config: %v", m.d, err)
	}
	m.checked, m.next, m.seenAt = 0, 0, 0
	from := len(m.own)
	if m.recut >= 0 && m.recut < from {
		from = m.recut
	}
	// Boot drops the finalized batches' records from its reports.
	low := 0
	if !m.w.quiet && m.w.chance(50) || m.w.chance(20) {
		n := len(m.w.at(uint64(max(1, len(m.w.chain)-worldDepth))).st.domains[m.d].entries)
		low = min(from, max(0, n-1-m.w.r.Intn(4)))
	}
	cs, ws := m.report(m.own[low:from])
	if m.client.ReportRecovered(uint64(from), cs, ws) != nil {
		return false
	}
	if cs, ws := m.report(m.own[from:]); len(cs) > 0 && m.client.ReportCommitted(cs, ws) != nil {
		return false
	}
	m.recut = -1
	return m.sync()
}

// sync waits until the supervisor has handled every frame so far.
func (m *modelWorker) sync() bool {
	_, err := m.client.FrontierHeight()
	return err == nil || m.client.Broken() == nil
}

// step is one pass of the worker's loop.
func (m *modelWorker) step() {
	w := m.w
	if m.conn == nil {
		if w.clock.now().Before(m.backoff) {
			return
		}
		if !m.start() {
			m.broken()
		}
		return
	}
	if !w.quiet && w.r.Intn(300) == 0 {
		w.counts["workers killed"]++
		w.logf("worker %d dies", m.d)
		m.stop()
		return
	}
	height, err := m.client.FrontierHeight()
	if err != nil {
		if m.client.Broken() != nil {
			m.broken()
		}
		return
	}
	if height <= worldDepth {
		return
	}
	// It follows what Settlement accepted.
	next, entries, err := m.client.AcceptedEntries(m.d, uint64(m.checked))
	if err != nil {
		w.counts["worker read: "+strings.Split(err.Error(), ":")[0]]++
		w.logf("worker %d: %v", m.d, err)
		if m.client.Broken() != nil {
			m.broken()
		}
		return
	}
	m.next = max(m.next, next)
	end := 0
	if len(m.own) > 0 {
		end = m.own[len(m.own)-1].to
	}
	for i, e := range entries {
		if m.checked >= len(m.own) {
			break
		}
		if settlement.EntryMatches(e, m.own[m.checked].c) == nil {
			m.checked++
			continue
		}
		if e.ExecutorPillar == worldMe {
			w.fail("worker %d halts: its batch %d differs from its own accepted one", m.d, m.checked)
		}
		m.follow(entries[i:], end, w.at(height - worldDepth).st.domains[m.d].inputs)
		return
	}
	// The follower has read the inputs up to the confirmed height.
	got := w.at(height - worldDepth).st.domains[m.d].inputs
	if uint64(m.checked) < min(m.next, uint64(len(m.own))) {
		return
	}
	var add []*worldBatch
	for len(add) < 1+w.r.Intn(3) {
		id := uint64(len(m.own) + len(add))
		if id >= m.next+m.sl.st.maxPending() {
			break
		}
		to := end + 1 + w.r.Intn(5)
		if id < m.next {
			// An aligned batch: Settlement has it already.
			if uint64(m.checked) != id || len(entries) == 0 || entries[len(entries)-1].BatchId < id {
				break
			}
			e := entries[id-entries[0].BatchId]
			for to = end + 1; seqOf(m.d, to-1) < e.LastInputSeq; {
				to++
			}
			if to > got {
				break
			}
			m.checked++
		} else if to > got {
			if to = got; to <= end || !w.chance(40) {
				break
			}
		}
		add = append(add, w.batchOf(m.d, id, end, to))
		end = to
	}
	if len(add) == 0 {
		return
	}
	m.own = append(m.own, add...)
	w.logf("worker %d commits batches %d-%d up to input %d", m.d, add[0].c.BatchID, len(m.own)-1, end)
	cs, ws := m.report(add)
	if m.client.ReportCommitted(cs, ws) != nil || !m.sync() {
		m.broken()
	}
}

// follow re-cuts the own batches after another member's accepted ones. It
// has executed the inputs up to end and can read those up to got. An
// accepted batch that ends above both is waited for, and until then
// nothing is reported.
func (m *modelWorker) follow(entries []*definition.BatchEntry, end, got int) {
	w := m.w
	k := m.checked
	out := append([]*worldBatch{}, m.own[:k]...)
	at := 0
	if k > 0 {
		at = out[k-1].to
	}
	for _, e := range entries {
		to := at
		for seqOf(m.d, to) <= e.LastInputSeq {
			to++
		}
		if to > max(end, got) {
			w.counts["re-cuts that wait for inputs"]++
			return
		}
		b := w.batchOf(m.d, uint64(len(out)), at, to)
		if err := settlement.EntryMatches(e, b.c); err != nil {
			w.fail("worker %d cannot follow batch %d: %v", m.d, e.BatchId, err)
		}
		out, at = append(out, b), to
	}
	m.checked = len(out)
	// The rest of the batch that held the last followed input, and then every
	// later one whole.
	for _, b := range m.own[k:] {
		if b.to > at {
			out, at = append(out, w.batchOf(m.d, uint64(len(out)), at, b.to)), b.to
		}
	}
	w.counts["re-cuts"]++
	w.logf("worker %d re-cuts from %d into %d batches", m.d, k, len(out)-k)
	m.own, m.recut = out, k
	if !w.quiet && w.chance(15) {
		w.counts["workers killed in a re-cut"]++
		m.stop()
		return
	}
	cs, ws := m.report(out[k:])
	if m.client.ReportRecovered(uint64(k), nil, nil) != nil || len(cs) > 0 && m.client.ReportCommitted(cs, ws) != nil || !m.sync() {
		m.broken()
		return
	}
	m.recut = -1
}

// broken is called when serve ended the session.
func (m *modelWorker) broken() {
	_ = m.conn.Close()
	err := <-m.done
	m.conn = nil
	m.backoff = m.w.clock.now().Add(3 * time.Second)
	if m.w.crash < 0 {
		m.w.crash = 0
		panic(worldCrash{})
	}
	if err != nil {
		m.w.fail("domain %d: serve ended with %v", m.d, err)
	}
}

func (st *workerState) maxPending() uint64 { return uint64(st.maxHeld - 2*workerBufferedInputs) }

// --- the test ---

func runSubWorld(t *testing.T, seed int64, counts map[string]int) {
	dir, err := os.MkdirTemp("", "sub")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = os.RemoveAll(dir) }()
	r := rand.New(rand.NewSource(seed))
	w := &subWorld{t: t, seed: seed, r: r, kp: testKeyPair(t), dir: dir, clock: worldClock{at: time.Unix(1_000_000, 0)}, built: map[[4]uint64]*worldBatch{},
		work: map[uint32]*modelWorker{}, counts: counts, sends: map[types.Hash]*sendInfo{}, priced: r.Intn(2) == 0, inputCap: 10 + r.Intn(40), steep: r.Intn(3) == 0, level: r.Intn(3) == 0}
	w.logLimit = int64([]int{2_000, 20_000, maxSendLogBytes}[r.Intn(3)])
	w.fused = uint64(150_000 + r.Intn(3)*300_000)
	if w.steep {
		w.fused += 100_000
	}
	for d := range 1 + r.Intn(3) {
		w.domains = append(w.domains, uint32(d+1))
	}
	log.SetOutput(w)
	defer log.SetOutput(io.Discard)
	first := &l1Momentum{m: &nom.Momentum{Version: 1, ChainIdentifier: 3, Height: 1, Hash: hashOf(4, 0), NextFusionPrice: dp.PriceScaleFactor}, st: l1State{domains: map[uint32]l1Domain{}, members: map[string]definition.ExecutorSetMember{}}}
	first.st.members[worldMe] = definition.ExecutorSetMember{PillarName: worldMe, ExecutorAddress: w.kp.Address, Status: definition.ExecutorStatusActive}
	if r.Intn(3) > 0 {
		first.st.members[worldOther] = definition.ExecutorSetMember{PillarName: worldOther, ExecutorAddress: types.Address{0, 2}, Status: definition.ExecutorStatusActive}
	}
	for _, d := range w.domains {
		first.st.domains[d] = l1Domain{}
		w.work[d] = &modelWorker{w: w, d: d, recut: -1}
	}
	if w.priced {
		first.m.Version = nom.DynamicPlasmaMomentumVersion
	}
	w.chain = []*l1Momentum{first}
	w.boot()

	faulty := 500 + r.Intn(1500)
	for i := 0; ; i++ {
		w.quiet = i >= faulty
		if w.quiet {
			w.lag, w.behind, w.errs, w.crash = 0, 0, 0, 0
		} else {
			if w.lag > 0 && w.chance(25) {
				w.lag = 0
			} else if w.lag == 0 && !w.level && w.r.Intn(150) == 0 {
				w.lag, w.poolSeen, w.oldCopy = 1+w.r.Intn(5), w.r.Intn(4), w.chance(50)
				if w.chance(25) {
					w.lag += w.r.Intn(20)
				}
				w.mixed = w.chance(50)
				w.counts["lags"]++
			}
			if w.errs > 0 && w.chance(10) {
				w.errs = 0
			} else if w.errs == 0 && w.r.Intn(120) == 0 {
				w.errs = 5 + w.r.Intn(60)
				w.counts["outages"]++
			}
			if w.crash == 0 && w.r.Intn(250) == 0 {
				w.crash = 1 + w.r.Intn(60)
			}
			if len(w.chain) > worldDepth+2 && w.r.Intn(90) == 0 {
				w.reorg(1 + w.r.Intn(worldDepth))
			}
		}
		w.clock.add(time.Second)
		w.guarded(func() { w.sup.sub.step(context.Background()) })
		for _, d := range w.domains {
			if w.chance(60) {
				w.guarded(func() { w.work[d].step() })
			}
		}
		if w.r.Intn(8) == 0 {
			w.momentum()
		}
		for _, sl := range w.sup.slots {
			sl.st.mu.Lock()
			fault := sl.st.fault
			sl.st.mu.Unlock()
			if fault != "" {
				w.fail("domain %d halted: %s", sl.w.DomainID, fault)
			}
		}
		if w.quiet {
			left := w.left()
			if left == "" {
				break
			}
			if i > faulty+20000 {
				for _, b := range w.pool {
					w.logf("POOL height %d %s %s pays %d of %d", b.Height, w.sends[b.Hash].rec, b.Hash.String()[:8], b.FusedPlasma, basePlasma(b.Data)*w.price(uint64(len(w.chain)))/dp.PriceScaleFactor)
				}
				w.fail("it does not end: %s", left)
			}
			if len(w.chain) > 4000 {
				w.fail("4000 momenta: %s", left)
			}
		}
	}
	for _, d := range w.domains {
		w.work[d].stop()
	}
	_ = w.lg.Close()
	st := w.at(uint64(len(w.chain))).st
	for _, x := range st.domains {
		counts["batches"] += len(x.entries)
		counts["withdrawals registered"] += len(x.done)
	}
	counts["momenta"] += len(w.chain)
	for _, s := range w.sends {
		if s.why != "" {
			counts[s.why]++
		} else {
			counts["never received"]++
		}
	}
}

// left says what is still to be done, or "".
func (w *subWorld) left() string {
	h := uint64(len(w.chain))
	if h <= worldDepth {
		return "nothing is confirmed"
	}
	var out []string
	s := w.at(h - worldDepth).st
	for _, d := range w.domains {
		x := s.domains[d]
		if x.inputs < w.inputCap || x.consumed < x.inputs {
			out = append(out, fmt.Sprintf("domain %d: %d of %d inputs in %d batches", d, x.consumed, w.inputCap, len(x.entries)))
			continue
		}
		n := 0
		for _, b := range x.batches {
			for i, id := range b.ids {
				if b.relay[i] && !x.done[id] {
					n++
				}
			}
		}
		if n > 0 || x.queue > 0 {
			out = append(out, fmt.Sprintf("domain %d: %d withdrawals to register, %d to release", d, n, x.queue))
		}
	}
	return strings.Join(out, "; ")
}

func TestSubmissionWorlds(t *testing.T) {
	worlds, _ := strconv.Atoi(os.Getenv("SUB_WORLDS"))
	if worlds == 0 {
		t.Skip("SUB_WORLDS says how many random chains to run")
	}
	first, _ := strconv.Atoi(os.Getenv("SUB_FIRST"))
	counts := map[string]int{}
	for i := range worlds {
		if os.Getenv("SUB_ALL") == "" {
			runSubWorld(t, int64(first+i), counts)
			continue
		}
		t.Run(strconv.Itoa(first+i), func(t *testing.T) { runSubWorld(t, int64(first+i), counts) })
	}
	t.Logf("%d worlds", worlds)
	var names []string
	for n := range counts {
		names = append(names, n)
	}
	sort.Strings(names)
	for _, n := range names {
		t.Logf("%8d %s", counts[n], n)
	}
}
