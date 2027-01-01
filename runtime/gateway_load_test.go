package runtime

import (
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/rand"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/zenon-network/go-zenon/common/trie"
	"github.com/zenon-network/go-zenon/common/types"
	"github.com/zenon-network/go-zenon/vm/embedded/definition"

	"github.com/Zeno-L2/zeno-executor/internal/codec"
)

// gatewayLoad are clients of one gateway that ask and listen while it polls, meets reorgs and
// restarts. Each answer has to hold what docs/gateway-api.md says of it, whatever happened in
// between, and what the subscriptions told has to end where a new read ends.
type gatewayLoad struct {
	g      *worldGateway
	web    *httptest.Server
	remote bool

	// gate is held by each request, and taken by a restart of the gateway.
	gate    sync.RWMutex
	stop    chan struct{}
	wg      sync.WaitGroup
	failure atomic.Pointer[string]
	opens   atomic.Int64
	top     [3]atomic.Uint64 // finalized id+1 seen since the gateway opened, by reader

	mu     sync.Mutex
	counts map[string]int

	ws   *wsMirror // of the running gateway; guarded by gate
	held bool      // gate is taken; only the test's own goroutine uses it
}

// sync compares what the subscriptions told with what the gateway says between two polls.
func (l *gatewayLoad) sync() {
	if l == nil || l.held || l.ws == nil {
		return
	}
	l.g.mu.Lock()
	defer l.g.mu.Unlock()
	l.ws.settle()
}

// look ends the test with what a client met.
func (l *gatewayLoad) look(fail func(string, ...any)) {
	if l != nil {
		if f := l.failure.Load(); f != nil {
			fail("a client: %s\n%s", *f, l.g.tail(12))
		}
	}
}

func newLoad(g *worldGateway) *gatewayLoad {
	l := &gatewayLoad{g: g, remote: g.upstream != "", stop: make(chan struct{}), counts: map[string]int{}}
	l.web = httptest.NewServer(g)
	l.connect()
	n := envInt("STF_LOAD", 0)
	for i := range min(n, 3) {
		l.wg.Add(1)
		go l.reader(i)
	}
	return l
}

func (l *gatewayLoad) fail(format string, args ...any) {
	s := fmt.Sprintf(format, args...)
	l.failure.CompareAndSwap(nil, &s)
}

func (l *gatewayLoad) count(what string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.counts[what]++
}

// close ends the clients. The gateway is still there.
func (l *gatewayLoad) close(counts map[string]int) {
	if l == nil {
		return
	}
	if l.held {
		l.held = false
		l.gate.Unlock()
	}
	close(l.stop)
	l.wg.Wait()
	l.gate.Lock()
	if l.ws != nil {
		l.ws.close()
		l.ws = nil
	}
	l.gate.Unlock()
	l.web.Close()
	for k, n := range l.counts {
		counts["load: "+k] += n
	}
}

// hold waits for the requests that run and starts none until release. Polls have stopped, so
// what the subscriptions told has to be what the gateway says now.
func (l *gatewayLoad) hold() {
	if l == nil || l.held {
		return
	}
	l.gate.Lock()
	l.held = true
	if l.ws != nil {
		l.ws.settle()
		l.ws.close()
		l.ws = nil
	}
}

func (l *gatewayLoad) release() {
	if l == nil || !l.held {
		return
	}
	l.held = false
	l.opens.Add(1)
	l.connect()
	for i := range l.top {
		l.top[i].Store(0)
	}
	l.gate.Unlock()
}

type loadAnswer struct {
	raw    string
	Result json.RawMessage
	Error  *struct {
		Code    int
		Message string
	}
}

// loadClient keeps its connections: the machine runs out of ports otherwise.
var loadClient = &http.Client{Transport: &http.Transport{MaxIdleConns: 64, MaxIdleConnsPerHost: 16}}

var errDown = errors.New("the gateway is down")

func (l *gatewayLoad) post(method, params string) (a loadAnswer, err error) {
	resp, err := loadClient.Post(l.web.URL, "application/json", strings.NewReader(fmt.Sprintf(`{"jsonrpc":"2.0","id":1,"method":"%s","params":%s}`, method, params)))
	if err != nil {
		return a, err
	}
	defer resp.Body.Close()
	b, err := io.ReadAll(resp.Body)
	if err != nil {
		return a, err
	}
	if resp.StatusCode != http.StatusOK {
		return a, errDown
	}
	a.raw = method + params + " -> " + string(b)
	return a, json.Unmarshal(b, &a)
}

// ask returns false for an error that a client has to live with.
func (l *gatewayLoad) ask(method, params string, into any) bool {
	a, err := l.post(method, params)
	if errors.Is(err, errDown) {
		l.count("down")
		return false
	}
	if err != nil {
		l.fail("%s%s: %v", method, params, err)
		return false
	}
	return l.took(method, a, into)
}

func (l *gatewayLoad) took(method string, a loadAnswer, into any) bool {
	if a.Error != nil {
		l.count(fmt.Sprintf("%s %d", method, a.Error.Code))
		switch a.Error.Code {
		case -32004, -32002:
		case -32005: // until the gateway has read the domain record
			if method != "zeno_read" || !strings.Contains(a.Error.Message, "has no such view") {
				l.fail("%.900s", a.raw)
			}
		default:
			l.fail("%.900s", a.raw)
		}
		return false
	}
	if err := json.Unmarshal(a.Result, into); err != nil {
		l.fail("%.900s: %v", a.raw, err)
		return false
	}
	l.count(method)
	return true
}

type u64s uint64

func (u *u64s) UnmarshalJSON(b []byte) error {
	s, err := strconv.Unquote(string(b))
	if err != nil {
		return err
	}
	n, err := strconv.ParseUint(s, 10, 64)
	*u = u64s(n)
	return err
}

type hexs []byte

func (h *hexs) UnmarshalJSON(b []byte) error {
	s, err := strconv.Unquote(string(b))
	if err != nil {
		return err
	}
	*h, err = hex.DecodeString(s)
	return err
}

// wasAccepted returns whether some chain of this world had an accepted batch id that ok takes.
func (w *stfWorld) wasAccepted(id uint64, ok func(*definition.BatchEntry) bool) bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	for _, e := range w.ever[id] {
		if ok(e) {
			return true
		}
	}
	return false
}

func (l *gatewayLoad) someSend(r *rand.Rand) types.Hash {
	l.g.w.mu.Lock()
	defer l.g.w.mu.Unlock()
	return l.g.w.sends[r.Intn(len(l.g.w.sends))].block.Hash
}

type loadHead struct {
	BatchID, LastInputSeq u64s
	PostStateRoot         types.Hash
	Verified              bool
}

type loadHeads struct {
	Status                     string
	InconsistentAt             *u64s
	Pending, Latest, Finalized *loadHead
}

func (l *gatewayLoad) checkHeads(h loadHeads, what string) {
	at := func(b *loadHead) uint64 {
		if b == nil {
			return 0
		}
		return uint64(b.BatchID) + 1
	}
	if h.InconsistentAt != nil || at(h.Finalized) > at(h.Latest) || (h.Pending != nil && at(h.Latest) > at(h.Pending)) {
		l.fail("%s: %+v %+v %+v %+v", what, h, h.Pending, h.Latest, h.Finalized)
	}
	for name, b := range map[string]*loadHead{"pending": h.Pending, "latest": h.Latest, "finalized": h.Finalized} {
		if b == nil {
			continue
		}
		if b.Verified != (uint64(b.BatchID) < at(h.Latest)) {
			l.fail("%s: %s has verified %v", what, name, b.Verified)
		}
		if b.Verified && !l.g.w.wasAccepted(uint64(b.BatchID), func(e *definition.BatchEntry) bool {
			return e.PostStateRoot == b.PostStateRoot && e.LastInputSeq == uint64(b.LastInputSeq)
		}) {
			l.fail("%s: %s %+v was never accepted", what, name, *b)
		}
	}
}

func (l *gatewayLoad) reader(i int) {
	defer l.wg.Done()
	r := rand.New(rand.NewSource(l.g.w.seed*31 + int64(i)))
	contracts, outboxes, bundles := map[string]bool{}, map[string]bool{}, map[string]bool{}
	pick := func(m map[string]bool) string {
		n := r.Intn(len(m) + 1)
		for k := range m {
			if n--; n < 0 {
				return k
			}
		}
		return strings.Repeat("00", 32)
	}
	for {
		select {
		case <-l.stop:
			return
		default:
		}
		if l.failure.Load() != nil {
			return
		}
		l.gate.RLock()
		l.one(i, r, contracts, outboxes, bundles, pick)
		l.gate.RUnlock()
		time.Sleep(time.Duration(r.Intn(400)) * time.Microsecond)
	}
}

func (l *gatewayLoad) one(i int, r *rand.Rand, contracts, outboxes, bundles map[string]bool, pick func(map[string]bool) string) {
	w := l.g.w
	tag := []string{`"latest"`, `"finalized"`, `"pending"`, fmt.Sprintf(`"%d"`, r.Intn(30))}[r.Intn(4)]
	if l.remote && tag == `"pending"` {
		tag = `"latest"`
	}
	switch n := r.Intn(9); n {
	case 0:
		var h loadHeads
		if !l.ask("zeno_getHead", "[1]", &h) {
			return
		}
		l.checkHeads(h, "zeno_getHead")
		if h.Finalized != nil {
			f := uint64(h.Finalized.BatchID) + 1
			if was := l.top[i].Swap(f); f < was {
				l.fail("finalized went from batch %d back to %d", was-1, f-1)
			}
		}
	case 1:
		var b struct {
			BatchID, FirstInputSeq, LastInputSeq                         u64s
			Verified                                                     bool
			PreStateRoot, PostStateRoot, ReceiptRoot, OutboxRoot, DaHash types.Hash
			Inputs                                                       []struct {
				GlobalInputIndex u64s
				SendHash         types.Hash
			}
		}
		if !l.ask("zeno_getBatch", "[1,"+tag+"]", &b) {
			return
		}
		bundles[b.DaHash.String()] = true
		if len(b.Inputs) == 0 || b.Inputs[0].GlobalInputIndex != b.FirstInputSeq || b.Inputs[len(b.Inputs)-1].GlobalInputIndex != b.LastInputSeq {
			l.fail("zeno_getBatch %s: inputs %+v are not %d to %d", tag, b.Inputs, b.FirstInputSeq, b.LastInputSeq)
		}
		if tag[1] != 'l' && tag[1] != 'f' && tag[1] != 'p' && tag != fmt.Sprintf(`"%d"`, b.BatchID) {
			l.fail("zeno_getBatch %s: batch %d", tag, b.BatchID)
		}
		if tag == `"latest"` && !b.Verified {
			l.fail("zeno_getBatch %s: not verified", tag)
		}
		if b.Verified && !w.wasAccepted(uint64(b.BatchID), func(e *definition.BatchEntry) bool {
			return e.DaHash == b.DaHash && e.ReceiptRoot == b.ReceiptRoot && e.OutboxRoot == b.OutboxRoot && e.PostStateRoot == b.PostStateRoot && e.PreStateRoot == b.PreStateRoot && e.FirstInputSeq == uint64(b.FirstInputSeq) && e.LastInputSeq == uint64(b.LastInputSeq)
		}) {
			l.fail("zeno_getBatch %s: batch %+v was never accepted", tag, b)
		}
	case 2:
		send := l.someSend(r)
		var x struct {
			BatchID  u64s
			Verified bool
			Tag      string
			Receipt  struct {
				BatchID, InputIndex     u64s
				ContractID              string
				EventCount, OutboxCount int
			}
			Events []struct{ InputIndex u64s }
			Outbox []struct {
				InputIndex u64s
				OutboxID   string
			}
		}
		if !l.ask("zeno_getReceipt", `["`+send.String()+`"]`, &x) {
			return
		}
		if x.Receipt.BatchID != x.BatchID || x.Receipt.EventCount != len(x.Events) || x.Receipt.OutboxCount != len(x.Outbox) || x.Verified != (x.Tag != "pending") {
			l.fail("zeno_getReceipt %s: %+v", send, x)
		}
		for _, e := range x.Events {
			if e.InputIndex != x.Receipt.InputIndex {
				l.fail("zeno_getReceipt %s: %+v", send, x)
			}
		}
		for _, o := range x.Outbox {
			outboxes[o.OutboxID] = true
			if o.InputIndex != x.Receipt.InputIndex {
				l.fail("zeno_getReceipt %s: %+v", send, x)
			}
		}
		if x.Receipt.ContractID != "" {
			contracts[x.Receipt.ContractID] = true
		}
		if x.Verified && !w.wasAccepted(uint64(x.BatchID), func(e *definition.BatchEntry) bool {
			return e.FirstInputSeq <= uint64(x.Receipt.InputIndex) && uint64(x.Receipt.InputIndex) <= e.LastInputSeq
		}) {
			l.fail("zeno_getReceipt %s: batch %d never had input %d", send, x.BatchID, x.Receipt.InputIndex)
		}
	case 3:
		l.proof(l.someSend(r))
	case 4:
		view := `"contract",{"contractId":"` + pick(contracts) + `"}`
		if r.Intn(2) == 0 {
			view = fmt.Sprintf(`"storage",{"contractId":"%s","key":"%s"}`, pick(contracts), hex.EncodeToString([]byte{byte('a' + r.Intn(6))}))
		}
		var x struct {
			BatchID       u64s
			Verified      bool
			PostStateRoot types.Hash
			Proofs        []struct {
				Path    types.Hash
				Present bool
				Value   *hexs
				Proof   hexs
			}
		}
		if !l.ask("zeno_read", "[1,"+view+","+tag+"]", &x) {
			return
		}
		for _, p := range x.Proofs {
			var ok bool
			var err error
			if p.Present {
				ok, err = trie.VerifyProofByPath(x.PostStateRoot, trie.Path(p.Path), *p.Value, p.Proof)
			} else {
				ok, err = trie.VerifyAbsenceByPath(x.PostStateRoot, trie.Path(p.Path), p.Proof)
			}
			if !ok || err != nil {
				l.fail("zeno_read %s %s: a proof of %s does not verify: %v", view, tag, p.Path, err)
			}
		}
		if x.Verified && !w.wasAccepted(uint64(x.BatchID), func(e *definition.BatchEntry) bool { return e.PostStateRoot == x.PostStateRoot }) {
			l.fail("zeno_read %s %s: batch %d never had root %s", view, tag, x.BatchID, x.PostStateRoot)
		}
	case 5, 6:
		l.list(r, tag, pick(contracts), outboxes)
	case 7:
		h := pick(bundles)
		var x struct {
			BatchID  u64s
			Verified bool
			DaHash   types.Hash
			Bundle   hexs
		}
		if !l.ask("zeno_getBundle", `["`+h+`"]`, &x) {
			return
		}
		if x.DaHash.String() != h || types.NewHash(x.Bundle) != x.DaHash {
			l.fail("zeno_getBundle %s: is %s, its bytes %s", h, x.DaHash, types.NewHash(x.Bundle))
		}
		if x.Verified && !w.wasAccepted(uint64(x.BatchID), func(e *definition.BatchEntry) bool { return e.DaHash == x.DaHash }) {
			l.fail("zeno_getBundle %s: batch %d never had it", h, x.BatchID)
		}
	case 8:
		h := pick(outboxes)
		var x struct {
			BatchID        u64s
			Verified       bool
			OutboxRoot     types.Hash
			OutboxID       string
			Message        hexs
			InclusionProof hexs
		}
		if !l.ask("zeno_getOutboxProof", `["`+h+`"]`, &x) {
			return
		}
		if err := codec.VerifyMerkleProof(x.OutboxRoot, x.Message, x.InclusionProof); err != nil || x.OutboxID != h {
			l.fail("zeno_getOutboxProof %s: %+v: %v", h, x, err)
		}
		if x.Verified && !w.wasAccepted(uint64(x.BatchID), func(e *definition.BatchEntry) bool { return e.OutboxRoot == x.OutboxRoot }) {
			l.fail("zeno_getOutboxProof %s: batch %d never had root %s", h, x.BatchID, x.OutboxRoot)
		}
	}
}

// proof runs the checks docs/gateway-api.md lists for a receipt proof.
func (l *gatewayLoad) proof(send types.Hash) {
	var x struct {
		BatchID, GlobalInputIndex          u64s
		Verified                           bool
		Tag                                string
		ReceiptRoot                        types.Hash
		InputData, Receipt, InclusionProof hexs
		Events                             []struct{ Event, InclusionProof hexs }
	}
	if !l.ask("zeno_getReceiptProof", `["`+send.String()+`"]`, &x) {
		return
	}
	bad := func(what string, err error) {
		l.fail("zeno_getReceiptProof %s, batch %d, %s: %s: %v", send, x.BatchID, x.Tag, what, err)
	}
	if err := codec.VerifyMerkleProof(x.ReceiptRoot, x.Receipt, x.InclusionProof); err != nil {
		bad("receipt", err)
	}
	rc, err := codec.DecodeReceipt(x.Receipt)
	if err != nil {
		bad("receipt", err)
		return
	}
	if rc.BatchID != uint64(x.BatchID) || rc.InputIndex != uint64(x.GlobalInputIndex) {
		bad("batch and input of the receipt", fmt.Errorf("%d, %d", rc.BatchID, rc.InputIndex))
	}
	if types.NewHash(x.InputData) != rc.InputHash || string(x.InputData[1:33]) != string(send[:]) {
		bad("input", nil)
	}
	if int(rc.EventCount) != len(x.Events) {
		bad("events", fmt.Errorf("%d of %d", len(x.Events), rc.EventCount))
	}
	for _, e := range x.Events {
		if err := codec.VerifyMerkleProof(rc.EventRoot, e.Event, e.InclusionProof); err != nil {
			bad("event", err)
		}
	}
	if x.Verified != (x.Tag != "pending") {
		bad("tag", nil)
	}
	if x.Verified && !l.g.w.wasAccepted(uint64(x.BatchID), func(e *definition.BatchEntry) bool { return e.ReceiptRoot == x.ReceiptRoot }) {
		bad("receiptRoot was never accepted", nil)
	}
}

type loadItem struct {
	BatchID          u64s
	Verified         bool
	GlobalInputIndex u64s
	InputIndex       u64s
	EventIndex       int
	OutboxIndex      int
	SendHash         types.Hash
	OutboxID         string
}

// list pages through a list while batches come and go.
func (l *gatewayLoad) list(r *rand.Rand, tag, contract string, outboxes map[string]bool) {
	w := l.g.w
	method := []string{"zeno_getInputs", "zeno_getEvents", "zeno_getOutbox"}[r.Intn(3)]
	from := uint64(0)
	if r.Intn(2) == 0 {
		from = uint64(r.Intn(12))
	}
	filter := fmt.Sprintf(`{"domainId":1,"toBatch":%s,"fromBatch":"%d","limit":%d`, tag, from, 1+r.Intn(9))
	whole := method == "zeno_getInputs"
	if method != "zeno_getOutbox" && r.Intn(3) == 0 {
		filter += `,"contractId":"` + contract + `"`
		whole = false
	}
	before := w.reorgs.Load()
	whole = whole && l.g.seenNow.Load() == before
	var last *loadItem
	var got []loadItem
	cursor := ""
	done := false
	for range 400 {
		f := filter
		if cursor != "" {
			f += `,"cursor":"` + cursor + `"`
		}
		var x struct {
			BatchID    *u64s
			Verified   bool
			Items      []loadItem
			NextCursor *string
		}
		a, err := l.post(method, "["+f+"}]")
		if err != nil {
			l.count("down")
			return
		}
		if a.Error != nil && a.Error.Code == -32602 && strings.Contains(a.Error.Message, "fromBatch") {
			return // above a batch id
		}
		if !l.took(method, a, &x) {
			return
		}
		// A pending batch goes when another one is accepted in its place, and its inputs are in
		// no batch until the gateway has that one.
		whole = whole && x.Verified
		for _, it := range x.Items {
			n := it.InputIndex
			if method == "zeno_getInputs" {
				n = it.GlobalInputIndex
			}
			it.InputIndex = n
			if it.OutboxID != "" {
				outboxes[it.OutboxID] = true
			}
			if last != nil && (it.InputIndex > last.InputIndex || it.InputIndex == last.InputIndex && (method == "zeno_getInputs" || it.EventIndex >= last.EventIndex && it.OutboxIndex >= last.OutboxIndex)) {
				l.fail("%s%s}: %+v after %+v", method, filter, it, *last)
			}
			if uint64(it.BatchID) < from || x.BatchID == nil || it.BatchID > *x.BatchID {
				l.fail("%s%s}: %+v is outside batches %d to %v", method, filter, it, from, x.BatchID)
			}
			if it.Verified && !w.wasAccepted(uint64(it.BatchID), func(e *definition.BatchEntry) bool {
				return e.FirstInputSeq <= uint64(n) && uint64(n) <= e.LastInputSeq
			}) {
				l.fail("%s%s}: batch %d never had input %d", method, filter, it.BatchID, n)
			}
			c := it
			last = &c
			got = append(got, it)
		}
		if x.NextCursor == nil {
			done = true
			break
		}
		cursor = *x.NextCursor
	}
	if !whole || !done || len(got) == 0 {
		return
	}
	// With no reorg meanwhile, nothing is left out.
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.reorgs.Load() != before || l.g.seenNow.Load() != before {
		return
	}
	at := map[uint64]int{}
	for k, in := range w.inputs {
		at[in.Ctx.GlobalInputIndex] = k
	}
	for i := 1; i < len(got); i++ {
		if at[uint64(got[i].InputIndex)] != at[uint64(got[i-1].InputIndex)]-1 {
			l.fail("%s%s}: input %d is followed by %d", method, filter, got[i-1].InputIndex, got[i].InputIndex)
		}
	}
	first := uint64(0)
	if from > 0 && from <= uint64(len(w.accepted)) {
		first = w.accepted[from-1].LastInputSeq + 1
	}
	if from == 0 && at[uint64(got[len(got)-1].InputIndex)] != 0 || from > 0 && uint64(got[len(got)-1].InputIndex) < first {
		l.fail("%s%s}: ends at input %d, not at %d", method, filter, got[len(got)-1].InputIndex, first)
	}
	l.count("whole lists")
}
