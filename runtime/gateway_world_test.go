package runtime

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math/big"
	"net/http"
	"net/http/httptest"
	"os"
	"regexp"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/zenon-network/go-zenon/common/types"
	"github.com/zenon-network/go-zenon/vm/embedded/definition"

	"github.com/Zeno-L2/zeno-executor/domain"
	"github.com/Zeno-L2/zeno-executor/internal/codec"
	"github.com/Zeno-L2/zeno-executor/internal/gateway"
	"github.com/Zeno-L2/zeno-executor/internal/recovery"
	"github.com/Zeno-L2/zeno-executor/internal/settlement"
	wasmreader "github.com/Zeno-L2/zeno-executor/plugins/wasm/reader"
)

// gatewayL1 is what a gateway reads of a world. When flaky, a read fails
// now and then.
type gatewayL1 struct {
	w     *stfWorld
	flaky *atomic.Bool
	down  *atomic.Bool // nothing is answered
	n     *atomic.Int64
	// last is the confirmed height it last answered.
	last *atomic.Uint64
}

var errAway = errors.New("the node is away")

func (g gatewayL1) away() error {
	if g.down.Load() {
		return errAway
	}
	if g.flaky.Load() && g.n.Add(1)%211 == 210 {
		return errAway
	}
	return nil
}

func (g gatewayL1) ConfirmedHeight() (uint64, error) {
	if err := g.away(); err != nil {
		return 0, err
	}
	g.w.mu.Lock()
	defer g.w.mu.Unlock()
	if g.w.frontier <= g.w.depth {
		return 0, errors.New("nothing is confirmed")
	}
	g.last.Store(g.w.frontier - g.w.depth)
	return g.w.frontier - g.w.depth, nil
}

func (g gatewayL1) At(h uint64) (gateway.SettlementView, error) {
	if err := g.away(); err != nil {
		return nil, err
	}
	g.w.mu.Lock()
	defer g.w.mu.Unlock()
	if h == 0 || h > g.w.frontier {
		return nil, fmt.Errorf("no momentum %d", h)
	}
	return gatewayView{g, h, g.w.moms[h-1].Momentum.Hash}, nil
}

func (g gatewayL1) ParentHash(h uint64, hash types.Hash) (types.Hash, error) {
	g.w.mu.Lock()
	defer g.w.mu.Unlock()
	if m := g.w.moms[h-1].Momentum; m.Hash == hash {
		return m.PreviousHash, nil
	}
	return types.Hash{}, errors.New("another momentum")
}

func (g gatewayL1) AdmittedBefore(_ uint32, h uint64, hash, _ types.Hash, _ uint64) (out []settlement.AdmittedInput, err error) {
	if err := g.away(); err != nil {
		return nil, err
	}
	g.w.mu.Lock()
	defer g.w.mu.Unlock()
	if g.w.moms[h-1].Momentum.Hash != hash {
		return nil, errors.New("another momentum")
	}
	for i, at := range g.w.received {
		if at == h {
			out = append(out, settlement.AdmittedInput{Send: g.w.sends[i].block.Hash, GlobalIndex: g.w.sends[i].index})
		}
	}
	return out, nil
}

func (g gatewayL1) Sender(_ context.Context, _ uint32, send types.Hash, data []byte, _ codec.RuntimeConfig, _ uint64) (types.Address, error) {
	if err := g.away(); err != nil {
		return types.Address{}, err
	}
	g.w.mu.Lock()
	defer g.w.mu.Unlock()
	for i, s := range g.w.sends {
		if s.block.Hash == send {
			if !bytes.Equal(g.w.inputs[i].Payload, data) {
				return types.Address{}, fmt.Errorf("input %d is not what send %s made", s.index, send)
			}
			return s.block.Address, nil
		}
	}
	return types.Address{}, fmt.Errorf("no send %s", send)
}

// gatewayView is Settlement at one momentum. Once a reorg has replaced it,
// every read fails, as a proof against its header would.
type gatewayView struct {
	g    gatewayL1
	h    uint64
	hash types.Hash
}

func (v gatewayView) enter() (accepted int, leave func(), err error) {
	if err := v.g.away(); err != nil {
		return 0, nil, err
	}
	w := v.g.w
	w.mu.Lock()
	if w.moms[v.h-1].Momentum.Hash != v.hash {
		w.mu.Unlock()
		return 0, nil, errors.New("the node is on another chain")
	}
	for accepted < len(w.at) && w.at[accepted] <= v.h {
		accepted++
	}
	return accepted, w.mu.Unlock, nil
}

func (v gatewayView) consumed(accepted int) (n int) {
	w := v.g.w
	if accepted == 0 {
		return 0
	}
	for w.sends[n].index <= w.accepted[accepted-1].LastInputSeq {
		if n++; n == len(w.sends) {
			break
		}
	}
	return n
}

func (v gatewayView) InputSequenceCursor(uint32) (*definition.InputSequenceCursor, error) {
	n, leave, err := v.enter()
	if err != nil {
		return nil, err
	}
	defer leave()
	return &definition.InputSequenceCursor{DomainId: 1, ConsumedInputCount: uint64(v.consumed(n)), NextBatchId: uint64(n)}, nil
}

func (v gatewayView) BatchEntry(_ uint32, id uint64) (*definition.BatchEntry, bool, error) {
	n, leave, err := v.enter()
	if err != nil {
		return nil, false, err
	}
	defer leave()
	if id >= uint64(n) {
		return nil, false, nil
	}
	e := *v.g.w.accepted[id]
	e.SubmittedAtHeight, e.FinalizeAtHeight = v.g.w.at[id]-1, v.g.w.at[id]+finality
	return &e, true, nil
}

func (v gatewayView) DomainInputOrdinal(_ uint32, o uint64) (*definition.DomainInputOrdinal, bool, error) {
	n, leave, err := v.enter()
	if err != nil {
		return nil, false, err
	}
	defer leave()
	w := v.g.w
	if o >= uint64(len(w.sends)) || w.received[o] > v.h || o < uint64(v.consumed(n)) {
		return nil, false, nil
	}
	return &definition.DomainInputOrdinal{DomainId: 1, Ordinal: o, GlobalInputIndex: w.sends[o].index, SourceAccountBlockHash: w.sends[o].block.Hash}, true, nil
}

func (v gatewayView) DomainInputCounter(uint32) (uint64, error) {
	_, leave, err := v.enter()
	if err != nil {
		return 0, err
	}
	defer leave()
	n := uint64(0)
	for n < uint64(len(v.g.w.received)) && v.g.w.received[n] <= v.h {
		n++
	}
	return n, nil
}

func (v gatewayView) ReceivedInputCounter() (uint64, error) {
	_, leave, err := v.enter()
	if err != nil {
		return 0, err
	}
	defer leave()
	n := uint64(0)
	for i, at := range v.g.w.received {
		if at <= v.h {
			n = v.g.w.sends[i].index + 1
		}
	}
	return n, nil
}

func (v gatewayView) DomainRecord(uint32) (*definition.DomainRecord, bool, error) {
	_, leave, err := v.enter()
	if err != nil {
		return nil, false, err
	}
	defer leave()
	r := &definition.DomainRecord{RuntimeKind: definition.RuntimeKindWASM, StfSpecHash: types.Hash{0xAA}, RuntimeConfig: v.g.w.configs[0].Encode(), ActivationHeight: 1}
	r.DomainId = 1
	if v.h >= v.g.w.change {
		r.StfSpecHash, r.RuntimeConfig = types.Hash{0xAB}, v.g.w.configs[1].Encode()
	}
	return r, true, nil
}

func (v gatewayView) OutboxProcessed(types.Hash) (bool, error) { return false, nil }

func (v gatewayView) Momentum() (uint64, uint64, types.Hash) { return v.h, 1000 + v.h, v.hash }

func (v gatewayView) AssetConfig(_ uint32, asset types.Hash) (*definition.AssetConfig, bool, error) {
	c, ok := v.g.w.caps[v.h][codec.AssetID(asset)]
	return &definition.AssetConfig{DomainId: 1, AssetId: asset, MaxBatchWithdrawal: new(big.Int).SetBytes(c[:])}, ok, nil
}

// worldGateway runs a gateway over the files of the executor of a world.
type worldGateway struct {
	w     *stfWorld
	files string // the executor's
	dir   string // the gateway's own
	l1    gatewayL1

	// mu is held by each poll.
	mu     sync.Mutex
	chain  *gateway.Chain
	seen   uint64 // the world's reorgs when the last good poll began
	top    uint64 // the highest confirmed height it polled at since it started
	polls  int
	err    error
	cancel context.CancelFunc
	done   chan struct{}

	logMu sync.Mutex
	log   []string
	skip  atomic.Int64 // of the clock

	upstream string // of a REMOTE gateway
	web      atomic.Pointer[gateway.Server]
	load     *gatewayLoad  // its clients; nil without STF_LOAD
	seenNow  atomic.Uint64 // seen, for the clients
}

// ServeHTTP serves the gateway's files while it runs.
func (g *worldGateway) ServeHTTP(rw http.ResponseWriter, r *http.Request) {
	if s := g.web.Load(); s != nil {
		s.ServeHTTP(rw, r)
		return
	}
	http.Error(rw, "down", http.StatusServiceUnavailable)
}

func newGateway(w *stfWorld, files string, flaky bool) *worldGateway {
	dir, err := os.MkdirTemp("", "gateway")
	if err != nil {
		w.t.Fatal(err)
	}
	g := &worldGateway{w: w, files: files, dir: dir, l1: gatewayL1{w: w, down: new(atomic.Bool), flaky: new(atomic.Bool), n: new(atomic.Int64), last: new(atomic.Uint64)}}
	g.l1.flaky.Store(flaky)
	return g
}

func (g *worldGateway) logf(format string, args ...any) {
	g.logMu.Lock()
	defer g.logMu.Unlock()
	g.log = append(g.log, fmt.Sprintf(format, args...))
}

func (g *worldGateway) tail(n int) string {
	g.logMu.Lock()
	defer g.logMu.Unlock()
	return strings.Join(g.log[max(0, len(g.log)-n):], "\n")
}

// open boots the gateway; loop polls it on its own.
func (g *worldGateway) open(loop bool) {
	ctx, cancel := context.WithCancel(context.Background())
	if loop && g.w.chance(envInt("STF_AWAY", 0)) {
		// The node does not answer yet, so a poll has to finish the boot.
		g.l1.down.Store(true)
		time.AfterFunc(time.Duration(1+g.w.random.Intn(30))*time.Millisecond, func() { g.l1.down.Store(false) })
	}
	for try := 0; ; try++ {
		d := gateway.DomainConfig{DomainID: 1, Source: "LOCAL", ExecutorStoragePath: g.files}
		if g.upstream != "" {
			d = gateway.DomainConfig{DomainID: 1, Source: "REMOTE", Upstreams: []string{g.upstream}}
		}
		c, err := gateway.OpenChain(ctx, g.dir, d, g.l1, g.l1, g.logf)
		if err == nil {
			g.chain = c
			g.web.Store(gateway.NewServer(gateway.Config{NetworkName: "testnet"}, []*gateway.Chain{c}, map[uint8]domain.Reader{definition.RuntimeKindWASM: wasmreader.New("testnet")}, func(string, ...any) {}))
			break
		}
		if try > 200 {
			g.w.t.Fatalf("the gateway does not boot: %v\n%s", err, g.tail(20))
		}
		time.Sleep(time.Millisecond)
	}
	// A millisecond here is 300 of the gateway's.
	began := time.Now()
	g.chain.SetClock(func() time.Time { return began.Add(300*time.Since(began) + time.Duration(g.skip.Load())) })
	g.top = 0
	g.cancel, g.done = cancel, make(chan struct{})
	g.load.release()
	if !loop {
		close(g.done)
		return
	}
	go func() {
		defer close(g.done)
		for ctx.Err() == nil {
			g.poll(ctx)
			time.Sleep(time.Millisecond)
		}
	}()
}

func (g *worldGateway) poll(ctx context.Context) {
	g.mu.Lock()
	defer g.mu.Unlock()
	began := g.w.reorgs.Load()
	g.err = g.chain.Poll(ctx)
	// A poll below an earlier one changes nothing, so it has not seen what
	// a reorg did.
	if h := g.l1.last.Load(); g.err == nil && h >= g.top {
		g.seen, g.top = began, h
		g.seenNow.Store(began)
	}
	g.polls++
}

func (g *worldGateway) close() {
	g.cancel()
	<-g.done
	g.load.hold()
	g.web.Store(nil)
	if err := g.chain.Close(); err != nil {
		g.w.t.Fatal(err)
	}
}

func (g *worldGateway) head() (gateway.Head, uint64, error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.chain.Head(), g.seen, g.err
}

func sameHead(b *gateway.BatchHead, e *definition.BatchEntry) bool {
	return b.PostStateRoot == e.PostStateRoot && b.LastInputSeq == e.LastInputSeq
}

// check compares what the gateway says with Settlement.
func (g *worldGateway) check(counts map[string]int, fail func(string, ...any)) {
	w := g.w
	var h gateway.Head
	var wrong bool
	look := func() {
		var seen uint64
		h, seen, _ = g.head()
		w.mu.Lock()
		defer w.mu.Unlock()
		wrong = h.Latest != nil && seen == w.reorgs.Load() && (h.Latest.BatchID >= uint64(len(w.accepted)) || !sameHead(h.Latest, w.accepted[h.Latest.BatchID]))
	}
	look()
	// The last poll may have met a chain that was still growing back.
	for try := 0; wrong && h.Status == gateway.StatusOK && try < 5; try++ {
		g.poll(context.Background())
		look()
	}
	switch {
	case h.Status == gateway.StatusInconsistent:
		fail("the gateway is INCONSISTENT at batch %d:\n%s", *h.InconsistentAt, g.tail(12))
	case wrong && h.Status == gateway.StatusOK:
		fail("latest is batch %d with input %d, which Settlement does not have:\n%s", h.Latest.BatchID, h.Latest.LastInputSeq, g.tail(12))
	}
}

// call answers one JSON-RPC request.
func call(s http.Handler, method, params string) string {
	req := httptest.NewRequest("POST", "/", strings.NewReader(fmt.Sprintf(`{"jsonrpc":"2.0","id":1,"method":"%s","params":%s}`, method, params)))
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()
	s.ServeHTTP(rec, req)
	return rec.Body.String()
}

// answers is what the gateway says to every read about the world.
func (g *worldGateway) answers() (names []string, out map[string]string) {
	s := g.web.Load()
	out = map[string]string{}
	ask := func(method, params string) string {
		k := method + params
		if _, ok := out[k]; !ok {
			names = append(names, k)
			out[k] = call(s, method, params)
		}
		return out[k]
	}
	pages := func(method, filter string) (items []json.RawMessage) {
		cursor := ""
		for range 1000 {
			f := `{"domainId":1,"limit":7` + filter
			if cursor != "" {
				f += `,"cursor":"` + cursor + `"`
			}
			var r struct {
				Result struct {
					Items      []json.RawMessage
					NextCursor *string
				}
			}
			if err := json.Unmarshal([]byte(ask(method, "["+f+"}]")), &r); err != nil {
				return items
			}
			items = append(items, r.Result.Items...)
			if r.Result.NextCursor == nil || *r.Result.NextCursor == "" {
				return items
			}
			cursor = *r.Result.NextCursor
		}
		return items
	}
	ask("zeno_chainInfo", "[1]")
	ask("zeno_getHead", "[1]")
	tags := []string{`"pending"`, `"latest"`, `"finalized"`}
	for i := range len(g.w.accepted) + 3 {
		tags = append(tags, fmt.Sprintf(`"%d"`, i))
	}
	contracts := map[string]bool{}
	for _, tag := range tags {
		var b struct {
			Result struct{ DaHash string }
		}
		_ = json.Unmarshal([]byte(ask("zeno_getBatch", "[1,"+tag+"]")), &b)
		if b.Result.DaHash != "" {
			ask("zeno_getBundle", `["`+b.Result.DaHash+`"]`)
			ask("zeno_getReceiptSidecar", `["`+b.Result.DaHash+`"]`)
		}
	}
	for _, e := range g.w.accepted {
		ask("zeno_getBundle", fmt.Sprintf(`["%s"]`, e.DaHash))
	}
	for _, s := range g.w.sends {
		ask("zeno_getReceiptProof", fmt.Sprintf(`["%s"]`, s.block.Hash))
		var r struct {
			Result struct {
				Receipt struct{ ContractId string }
				Outbox  []struct{ OutboxId string }
			}
		}
		_ = json.Unmarshal([]byte(ask("zeno_getReceipt", fmt.Sprintf(`["%s"]`, s.block.Hash))), &r)
		if c := r.Result.Receipt.ContractId; c != "" {
			contracts[c] = true
		}
		for _, o := range r.Result.Outbox {
			ask("zeno_getOutboxProof", `["`+o.OutboxId+`"]`)
		}
	}
	pages("zeno_getInputs", `,"toBatch":"pending"`)
	pages("zeno_getEvents", `,"toBatch":"pending"`)
	pages("zeno_getOutbox", `,"toBatch":"pending"`)
	pages("zeno_getOutbox", fmt.Sprintf(`,"toBatch":"pending","recipient":"%s"`, types.Address{0, 0x55}))
	for k := range 8 {
		pages("zeno_getInputs", fmt.Sprintf(`,"inputKind":%d`, k+1))
	}
	for a := range 3 {
		addr := types.Address{0, 1 + byte(a)}
		pages("zeno_getInputs", fmt.Sprintf(`,"toBatch":"pending","sender":"%s"`, addr))
		for _, tag := range tags[:3] {
			ask("zeno_read", fmt.Sprintf(`[1,"contractsByDeployer",{"address":"%s"},%s]`, addr, tag))
		}
	}
	var ids []string
	for c := range contracts {
		ids = append(ids, c)
	}
	slices.Sort(ids)
	for _, c := range ids {
		pages("zeno_getInputs", `,"toBatch":"pending","contractId":"`+c+`"`)
		pages("zeno_getEvents", `,"toBatch":"pending","contractId":"`+c+`"`)
		for _, tag := range tags[:3] {
			var v struct {
				Result struct {
					Result struct{ SourceCodeHash string }
				}
			}
			_ = json.Unmarshal([]byte(ask("zeno_read", `[1,"contract",{"contractId":"`+c+`"},`+tag+`]`)), &v)
			if h := v.Result.Result.SourceCodeHash; h != "" {
				ask("zeno_read", `[1,"module",{"sourceCodeHash":"`+h+`"},`+tag+`]`)
			}
			for k := range 6 {
				ask("zeno_read", fmt.Sprintf(`[1,"storage",{"contractId":"%s","key":"%s"},%s]`, c, hex.EncodeToString([]byte{byte('a' + k)}), tag))
			}
		}
	}
	return names, out
}

// settle polls g until nothing changes any more.
func (g *worldGateway) settle() gateway.Head {
	var prev string
	still := 0
	defer g.l1.flaky.Store(g.l1.flaky.Swap(false))
	for i := 0; i < 4000; i++ {
		// A read that failed is tried again after a minute.
		g.skip.Add(int64(2 * time.Minute))
		g.poll(context.Background())
		h, _, err := g.head()
		b, _ := json.Marshal(h)
		if s := string(b); err == nil && s == prev {
			if still++; still > 5 {
				return h
			}
		} else {
			prev, still = s, 0
		}
		time.Sleep(time.Millisecond / 2)
	}
	g.w.t.Fatalf("the gateway does not settle: %v\n%s", g.err, g.tail(10))
	return gateway.Head{}
}

// compare asks a gateway that has seen the whole world, and a new one
// over the same files, about everything. The executor must be stopped.
func (g *worldGateway) compare(counts map[string]int, fail func(string, ...any), end bool) {
	g.cancel()
	<-g.done
	// It may keep the domain record for ten minutes.
	g.skip.Add(int64(11 * time.Minute))
	old := g.settle()
	g.load.hold()
	fresh := newGateway(g.w, g.files, false)
	fresh.open(false)
	want := fresh.settle()
	defer func() {
		fresh.close()
		_ = os.RemoveAll(fresh.dir)
		if err := g.chain.Close(); err != nil {
			fail("%v", err)
		}
		g.open(true)
	}()
	if want.Status == gateway.StatusInconsistent {
		// The executor was stopped while it cut its batches again. A gateway waits ten minutes
		// for that, which pass here, and docs/gateway.md has it restarted afterwards.
		at := *want.InconsistentAt
		rec, ok, err := recovery.ReadBatchRecord(recovery.ResolveLayout(g.files, 1), at)
		if err == nil && at < uint64(len(g.w.accepted)) && (!ok || rec.DAHash != g.w.accepted[at].DaHash || rec.LastInputSeq != g.w.accepted[at].LastInputSeq) &&
			strings.Contains(fresh.tail(3), "the executor is re-cutting its batches") {
			counts["gateway: no comparison in the middle of a re-cut"]++
			return
		}
		fail("a new gateway is INCONSISTENT:\n%s", fresh.tail(10))
	}
	names, a := g.answers()
	_, b := fresh.answers()
	for _, n := range names {
		if a[n] != b[n] {
			fail("%s\n has %.600s\nwant %.600s\n%s\n--\n%s", n, a[n], b[n], g.tail(12), fresh.tail(6))
		}
	}
	counts["gateway: answers compared"] += len(names)
	counts["gateway: comparisons"]++
	if end && (old.Status != gateway.StatusOK || old.Latest == nil || old.Latest.BatchID+1 != uint64(len(g.w.accepted)) || !sameHead(old.Latest, g.w.accepted[old.Latest.BatchID])) {
		fail("the gateway ended as %+v, want %d batches\n%s", old, len(g.w.accepted), g.tail(12))
	}
	if old.Pending != nil && old.Latest != nil && old.Pending.BatchID > old.Latest.BatchID {
		counts["gateway: comparisons with pending batches"]++
	}
	// The executor can have batches above one the gateway still waits for.
	pos, ok, err := recovery.ReadCursor(recovery.ResolveLayout(g.files, 1))
	if err == nil && ok && g.w.onChain(pos) && pos != g.w.behind && old.Pending != nil && old.Pending.BatchID+1 < pos.NextBatchID {
		counts["gateway: pending is below the executor's newest batch"]++
	}
}

var pendingOf = regexp.MustCompile(`"pending":\{[^}]*\}`)

// compareRemote asks a REMOTE gateway what the LOCAL one it copies knows.
func (g *worldGateway) compareRemote(local *worldGateway, counts map[string]int, fail func(string, ...any)) {
	names, a := g.answers()
	_, b := local.answers()
	for _, n := range names {
		if strings.HasPrefix(n, "zeno_getHead") {
			// It has no pending batches, and says nothing else that differs.
			b[n] = pendingOf.ReplaceAllString(b[n], `"pending":null`)
		} else if strings.Contains(n, "pending") || strings.HasPrefix(n, "zeno_chainInfo") {
			continue
		}
		if a[n] != b[n] {
			fail("REMOTE %s\n has %.600s\nwant %.600s\n%s", n, a[n], b[n], g.tail(12))
		}
		counts["gateway: REMOTE answers compared"]++
	}
}

// waitEnd lets the chain go on until the gateway has everything.
func (g *worldGateway) waitEnd(counts map[string]int, fail func(string, ...any)) {
	w := g.w
	for until := time.Now().Add(30 * time.Second); ; time.Sleep(2 * time.Millisecond) {
		g.check(counts, fail)
		h, _, err := g.head()
		if err == nil && h.Status == gateway.StatusOK && h.Finalized != nil && h.Finalized.BatchID+1 == uint64(len(w.accepted)) {
			return
		}
		if w.frontier < uint64(len(w.moms)) {
			w.advance(1)
		}
		if time.Now().After(until) {
			fail("the gateway is at %+v, error %v, want %d batches\n%s", h, err, len(w.accepted), g.tail(12))
		}
	}
}

// worldGateways are a LOCAL gateway over the executor's files and a REMOTE
// one that fetches from it.
type worldGateways struct {
	local, remote *worldGateway
	web           *httptest.Server
	counts        map[string]int
	fail          func(string, ...any)
}

func newGateways(w *stfWorld, files string, counts map[string]int, fail func(string, ...any)) *worldGateways {
	gs := &worldGateways{local: newGateway(w, files, true), remote: newGateway(w, files, true), counts: counts, fail: fail}
	gs.local.open(true)
	gs.web = httptest.NewServer(gs.local)
	gs.remote.upstream = gs.web.URL
	gs.remote.open(true)
	if envInt("STF_LOAD", 0) > 0 {
		gs.local.load, gs.remote.load = newLoad(gs.local), newLoad(gs.remote)
	}
	return gs
}

func (gs *worldGateways) close() {
	for _, g := range []*worldGateway{gs.remote, gs.local} {
		g.close()
		g.load.close(gs.counts)
		_ = os.RemoveAll(g.dir)
	}
	gs.web.Close()
}

// step looks at both while the world goes on, restarts one now and then,
// and sometimes compares the first with a new one.
func (gs *worldGateways) step(r *worldRun) {
	w := gs.local.w
	for _, g := range []*worldGateway{gs.local, gs.remote} {
		g.check(gs.counts, gs.fail)
		if w.chance(40) {
			g.load.sync()
		}
		g.load.look(gs.fail)
		if w.chance(8) {
			g.close()
			g.open(true)
			gs.counts["gateway: restarts"]++
		}
	}
	if w.frontier > w.depth && w.chance(6) {
		r.stop(false)
		gs.local.compare(gs.counts, gs.fail, false)
		r.start()
	}
}

// end compares everything once every batch is final.
func (gs *worldGateways) end() {
	for _, g := range []*worldGateway{gs.local, gs.remote} {
		g.waitEnd(gs.counts, gs.fail)
	}
	if filters, requests := envInt("STF_FILTER", 0), envInt("STF_FUZZ", 0); filters+requests > 0 {
		for _, g := range []*worldGateway{gs.local, gs.remote} {
			g.cancel()
			<-g.done
			filterGateway(g, filters, gs.counts, gs.fail)
			fuzzGateway(g, requests, gs.counts, gs.fail)
		}
	}
	gs.remote.compareRemote(gs.local, gs.counts, gs.fail)
	gs.local.compare(gs.counts, gs.fail, true)
	gs.local.load.look(gs.fail)
	gs.remote.load.look(gs.fail)
}
