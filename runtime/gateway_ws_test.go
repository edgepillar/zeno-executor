package runtime

import (
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"math/rand"
	"reflect"
	"strings"
	"sync"
	"time"

	"github.com/gorilla/websocket"
)

type mirrorReceipt struct {
	Batch    uint64
	Tag      string
	Verified bool
}

type mirrorEvents struct {
	Verified bool
	Count    int
}

// wsMirror is a WebSocket client that keeps what its subscriptions told it, after one read of
// each. A note that came after the read was asked for counts more than the read: the gateway can
// write it before the answer that it is newer than.
type wsMirror struct {
	l    *gatewayLoad
	conn *websocket.Conn
	done chan struct{}
	wmu  sync.Mutex

	mu       sync.Mutex
	next     int
	replies  map[int]func(loadAnswer)
	subs     map[string]string
	open     int // requests without an answer
	waits    int // requests to send again
	notes    map[string]int
	seen     map[string]map[string]bool // what notes named since the read, by subscription kind
	heads    [3]loadHead
	receipts map[string]mirrorReceipt
	events   map[string]map[uint64]mirrorEvents
}

func headsOf(h loadHeads) (out [3]loadHead) {
	for i, b := range []*loadHead{h.Pending, h.Latest, h.Finalized} {
		if b != nil {
			out[i] = *b
			out[i].BatchID++
		}
	}
	return out
}

func (l *gatewayLoad) connect() {
	conn, _, err := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(l.web.URL, "http")+"/", nil)
	if err != nil {
		l.fail("websocket: %v", err)
		return
	}
	m := &wsMirror{l: l, conn: conn, done: make(chan struct{}), replies: map[int]func(loadAnswer){}, subs: map[string]string{}, notes: map[string]int{}, seen: map[string]map[string]bool{},
		receipts: map[string]mirrorReceipt{}, events: map[string]map[uint64]mirrorEvents{"latest": {}, "pending": {}}}
	l.ws = m
	go m.read()

	m.subscribe("heads", `"heads",1`, "zeno_getHead", "[1]", func(a loadAnswer) {
		var h loadHeads
		if l.took("zeno_getHead", a, &h) && !m.touched("heads", "") {
			m.heads = headsOf(h)
		}
	})
	r := rand.New(rand.NewSource(l.g.w.seed*77 + l.opens.Load()))
	for range 10 {
		h := l.someSend(r).String()
		var read func(a loadAnswer)
		read = func(a loadAnswer) {
			x, ok := l.receiptNow(a)
			if !ok {
				// The gateway has not finished booting.
				m.later(func() { m.ask("zeno_getReceipt", `["`+h+`"]`, read) })
				return
			}
			if !m.touched("receipt "+h, "") {
				m.receipts[h] = x
			}
		}
		m.subscribe("receipt "+h, `"receipt","`+h+`"`, "zeno_getReceipt", `["`+h+`"]`, read)
	}
	for _, tag := range []string{"latest", "pending"} {
		if l.remote && tag == "pending" {
			continue
		}
		m.subscribe("events "+tag, `"events",{"domainId":1},"`+tag+`"`, "zeno_getEvents", `[{"domainId":1,"limit":100,"toBatch":"`+tag+`"}]`, func(a loadAnswer) { m.eventsRead(tag, a) })
	}
}

func (l *gatewayLoad) receiptNow(a loadAnswer) (m mirrorReceipt, ok bool) {
	if a.Error != nil && a.Error.Code == -32004 {
		return m, true
	}
	var x struct {
		BatchID  u64s
		Tag      string
		Verified bool
	}
	if !l.took("zeno_getReceipt", a, &x) {
		return m, false
	}
	return mirrorReceipt{uint64(x.BatchID) + 1, x.Tag, x.Verified}, true
}

// touched reports whether a note of the subscription named key since the read was asked for.
func (m *wsMirror) touched(sub, key string) bool { return m.seen[sub][key] }

func (m *wsMirror) eventsRead(tag string, a loadAnswer) {
	var x struct {
		Items      []loadItem
		NextCursor *string
	}
	if !m.l.took("zeno_getEvents", a, &x) {
		return
	}
	// The pages of one read are one walk: what is new above it comes as a note.
	for _, it := range x.Items {
		id := uint64(it.BatchID)
		if m.touched("events "+tag, fmt.Sprint(id)) {
			continue
		}
		e := m.events[tag][id]
		m.events[tag][id] = mirrorEvents{it.Verified || e.Verified, e.Count + 1}
	}
	if x.NextCursor != nil {
		m.ask("zeno_getEvents", fmt.Sprintf(`[{"domainId":1,"limit":100,"toBatch":"%s","cursor":"%s"}]`, tag, *x.NextCursor), func(a loadAnswer) { m.eventsRead(tag, a) })
	}
}

// ask sends a request; then runs on the reader with m.mu held. The caller holds m.mu.
func (m *wsMirror) ask(method, params string, then func(loadAnswer)) {
	if envInt("STF_HTTP", 0) > 0 && method != "zeno_subscribe" {
		// The client reads over a connection of its own.
		m.open++
		go func() {
			a, err := m.l.post(method, params)
			m.mu.Lock()
			defer m.mu.Unlock()
			m.open--
			if errors.Is(err, errDown) {
				return // it closes
			}
			if err != nil {
				m.l.fail("%s%s: %v", method, params, err)
				return
			}
			then(a)
		}()
		return
	}
	m.next++
	id := m.next
	m.replies[id] = then
	m.open++
	msg := fmt.Sprintf(`{"jsonrpc":"2.0","id":%d,"method":"%s","params":%s}`, id, method, params)
	go func() {
		m.wmu.Lock()
		defer m.wmu.Unlock()
		_ = m.conn.WriteMessage(websocket.TextMessage, []byte(msg))
	}()
}

// later runs what a client does again after a while.
func (m *wsMirror) later(again func()) {
	m.waits++
	time.AfterFunc(2*time.Millisecond, func() {
		m.mu.Lock()
		defer m.mu.Unlock()
		m.waits--
		select {
		case <-m.done:
		default:
			again()
		}
	})
}

func (m *wsMirror) subscribe(kind, params, method, readParams string, read func(loadAnswer)) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.subscribeLocked(kind, params, method, readParams, read)
}

func (m *wsMirror) subscribeLocked(kind, params, method, readParams string, read func(loadAnswer)) {
	m.ask("zeno_subscribe", "["+params+"]", func(a loadAnswer) {
		var id string
		if !m.l.took("zeno_subscribe", a, &id) {
			// An events subscription needs the domain record.
			m.later(func() { m.subscribeLocked(kind, params, method, readParams, read) })
			return
		}
		m.subs[id] = kind
		m.seen[kind] = map[string]bool{}
		m.ask(method, readParams, read)
	})
}

func (m *wsMirror) read() {
	defer close(m.done)
	for {
		_, msg, err := m.conn.ReadMessage()
		if err != nil {
			return
		}
		m.mu.Lock()
		m.took(msg)
		m.mu.Unlock()
	}
}

func (m *wsMirror) took(msg []byte) {
	l := m.l
	var x struct {
		ID     *int
		Params *struct {
			Subscription string
			Result       json.RawMessage
		}
		loadAnswer
	}
	if err := json.Unmarshal(msg, &x); err != nil {
		l.fail("websocket: %s: %v", msg, err)
		return
	}
	if x.Params == nil {
		then := m.replies[*x.ID]
		delete(m.replies, *x.ID)
		m.open--
		x.raw = string(msg)
		then(x.loadAnswer)
		return
	}
	kind := m.subs[x.Params.Subscription]
	m.notes[strings.Fields(kind + " ?")[0]]++
	switch {
	case kind == "":
		l.fail("websocket: a note of no subscription: %s", msg)
	case kind == "heads":
		var h loadHeads
		if err := json.Unmarshal(x.Params.Result, &h); err != nil {
			l.fail("websocket: %s: %v", msg, err)
			return
		}
		l.checkHeads(h, "heads note")
		m.heads, m.seen[kind][""] = headsOf(h), true
	case strings.HasPrefix(kind, "receipt "):
		var n struct {
			BatchID  u64s
			SendHash string
			Tag      string
			Verified bool
			Removed  bool
		}
		if err := json.Unmarshal(x.Params.Result, &n); err != nil || kind != "receipt "+n.SendHash {
			l.fail("websocket: %s: %v", msg, err)
			return
		}
		m.seen[kind][""] = true
		if n.Removed {
			m.receipts[n.SendHash] = mirrorReceipt{}
		} else {
			m.receipts[n.SendHash] = mirrorReceipt{uint64(n.BatchID) + 1, n.Tag, n.Verified}
		}
	default:
		tag := strings.TrimPrefix(kind, "events ")
		var n struct {
			BatchID  u64s
			Verified bool
			Removed  bool
			Count    int
		}
		if err := json.Unmarshal(x.Params.Result, &n); err != nil {
			l.fail("websocket: %s: %v", msg, err)
			return
		}
		id := uint64(n.BatchID)
		m.seen[kind][fmt.Sprint(id)] = true
		if n.Removed {
			delete(m.events[tag], id)
		} else {
			m.events[tag][id] = mirrorEvents{n.Verified, n.Count}
		}
	}
}

// settle waits until the mirror is what the gateway says. No poll runs.
func (m *wsMirror) settle() {
	l := m.l
	if l.failure.Load() != nil {
		return
	}
	var now loadHeads
	if !l.ask("zeno_getHead", "[1]", &now) {
		return
	}
	events := map[string]map[uint64]mirrorEvents{"latest": {}, "pending": {}}
	for tag := range events {
		if l.remote && tag == "pending" {
			continue
		}
		for cursor := ""; ; {
			var x struct {
				Items      []loadItem
				NextCursor *string
			}
			if !l.ask("zeno_getEvents", `[{"domainId":1,"toBatch":"`+tag+`"`+cursor+`}]`, &x) {
				return
			}
			for _, it := range x.Items {
				e := events[tag][uint64(it.BatchID)]
				events[tag][uint64(it.BatchID)] = mirrorEvents{it.Verified, e.Count + 1}
			}
			if x.NextCursor == nil {
				break
			}
			cursor = `,"cursor":"` + *x.NextCursor + `"`
		}
	}
	receipts := map[string]mirrorReceipt{}
	m.mu.Lock()
	for tag := range events {
		if m.seen["events "+tag] == nil {
			delete(events, tag) // not subscribed yet
		}
	}
	var sends []string
	for _, kind := range m.subs {
		if h, ok := strings.CutPrefix(kind, "receipt "); ok {
			sends = append(sends, h)
		}
	}
	m.mu.Unlock()
	for _, h := range sends {
		a, err := l.post("zeno_getReceipt", `["`+h+`"]`)
		if err != nil {
			l.fail("%v", err)
			return
		}
		x, ok := l.receiptNow(a)
		if !ok {
			return // it has not finished booting
		}
		receipts[h] = x
	}
	for until := time.Now().Add(5 * time.Second); ; time.Sleep(200 * time.Microsecond) {
		m.mu.Lock()
		wrong := ""
		switch {
		case m.open > 0:
			wrong = fmt.Sprintf("%d requests have no answer", m.open)
		case m.heads != headsOf(now):
			wrong = fmt.Sprintf("heads: told %+v, is %+v", m.heads, headsOf(now))
		}
		for tag, is := range events {
			if !reflect.DeepEqual(is, m.events[tag]) && wrong == "" {
				wrong = fmt.Sprintf("events %s: told %+v, is %+v", tag, m.events[tag], is)
			}
		}
		for h, x := range receipts {
			if m.receipts[h] != x && wrong == "" {
				wrong = fmt.Sprintf("receipt %s: told %+v, is %+v", h, m.receipts[h], x)
			}
		}
		notes := maps.Clone(m.notes)
		m.mu.Unlock()
		if wrong == "" {
			l.count("subscriptions compared")
			l.mu.Lock()
			for k, n := range notes {
				l.counts["notes of "+k] += n
			}
			l.mu.Unlock()
			return
		}
		if time.Now().After(until) {
			l.fail("websocket: %s\n%s", wrong, l.g.tail(12))
			return
		}
		select {
		case <-m.done:
			l.fail("websocket: the connection ended: %s", wrong)
			return
		default:
		}
	}
}

func (m *wsMirror) close() {
	_ = m.conn.Close()
	<-m.done
}
