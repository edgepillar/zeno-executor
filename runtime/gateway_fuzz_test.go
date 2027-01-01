package runtime

import (
	"bytes"
	"encoding/json"
	"fmt"
	"math/rand"
	"net/http"
	"net/http/httptest"
	"runtime"
	"strings"
	"time"
	"unicode/utf8"
)

// requestFuzz sends a gateway requests that are nearly right: every request the comparison makes
// of a finished world, with one to four things changed in it. Each answer has to be valid, of the
// form of JSON-RPC, the same the second time, and never an internal error.
type requestFuzz struct {
	r    *rand.Rand
	pool []string // JSON values that occur in valid requests
	reqs [][2]string
	slow time.Duration
	most uint64
	what [2]string
}

var oddValues = []string{
	`null`, `true`, `false`, `0`, `-0`, `-1`, `1`, `1.0`, `1e0`, `1e400`, `0.5`, `4294967295`, `4294967296`, `18446744073709551615`, `18446744073709551616`, `99999999999999999999999999`,
	`""`, `" "`, `"0"`, `"00"`, `"-1"`, `"+1"`, `"1e3"`, `"18446744073709551615"`, `"18446744073709551616"`, `"pending"`, `"latest"`, `"finalized"`, `"Latest"`, `"earliest"`, `"null"`, `"\u0000"`, `"\ud800"`, `"\u017f"`, "\"\xff\"",
	`[]`, `{}`, `[[]]`, `[null]`, `[""]`, `{"":null}`, `[1,1]`, `{"domainId":1,"domainId":2}`, `{"DomainId":1}`,
	`"contracts/1"`, `"contract"`, `"storage"`, `"module"`, `"contractsByDeployer"`, `"heads"`, `"receipt"`, `"events"`,
	`"z1qqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqsggv2f"`, `"z1qqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqsggv2g"`, `"Z1QQQQQQQQQQQQQQQQQQQQQQQQQQQQQQQQSGGV2F"`,
}

func (f *requestFuzz) odd() string {
	switch f.r.Intn(9) {
	case 0:
		return `"` + strings.Repeat([]string{"0", "f", "F", "g", "é", `\n`}[f.r.Intn(6)], []int{1, 31, 32, 63, 64, 65, 66, 128, 5000}[f.r.Intn(9)]) + `"`
	case 1:
		n := []int{1, 17, 65, 256, 257, 3000}[f.r.Intn(6)]
		return "[" + strings.TrimSuffix(strings.Repeat(f.pool[f.r.Intn(len(f.pool))]+",", n), ",") + "]"
	case 2:
		n := []int{10, 200, 9999, 10001}[f.r.Intn(4)]
		return strings.Repeat("[", n) + strings.Repeat("]", n)
	case 3, 4, 5:
		return f.pool[f.r.Intn(len(f.pool))]
	}
	return oddValues[f.r.Intn(len(oddValues))]
}

// change returns v with one thing changed somewhere in it.
func (f *requestFuzz) change(v string) string {
	var arr []json.RawMessage
	if strings.HasPrefix(v, "[") && json.Unmarshal([]byte(v), &arr) == nil && f.r.Intn(8) != 0 {
		parts := make([]string, len(arr))
		for i, a := range arr {
			parts[i] = string(a)
		}
		switch n := f.r.Intn(6); {
		case n == 0:
			i := f.r.Intn(len(parts) + 1)
			parts = append(parts[:i], append([]string{f.odd()}, parts[i:]...)...)
		case n == 1 && len(parts) > 0:
			i := f.r.Intn(len(parts))
			parts = append(parts[:i], parts[i+1:]...)
		case len(parts) > 0:
			i := f.r.Intn(len(parts))
			parts[i] = f.change(parts[i])
		}
		return "[" + strings.Join(parts, ",") + "]"
	}
	if strings.HasPrefix(v, "{") && f.r.Intn(8) != 0 {
		dec := json.NewDecoder(strings.NewReader(v))
		_, _ = dec.Token()
		var keys, vals []string
		for dec.More() {
			k, err := dec.Token()
			var raw json.RawMessage
			if err != nil || dec.Decode(&raw) != nil {
				return f.odd()
			}
			kb, _ := json.Marshal(k)
			keys, vals = append(keys, string(kb)), append(vals, string(raw))
		}
		names := []string{`"limit"`, `"cursor"`, `"fromBatch"`, `"toBatch"`, `"contractId"`, `"sender"`, `"inputKind"`, `"topics"`, `"recipient"`, `"domainId"`, `"x"`, `"Limit"`, `"kind"`, `"key"`, `"address"`}
		switch n := f.r.Intn(6); {
		case n <= 1:
			keys, vals = append(keys, names[f.r.Intn(len(names))]), append(vals, f.odd())
		case n == 2 && len(keys) > 0:
			i := f.r.Intn(len(keys))
			keys, vals = append(keys[:i], keys[i+1:]...), append(vals[:i], vals[i+1:]...)
		case n == 3 && len(keys) > 0:
			keys[f.r.Intn(len(keys))] = names[f.r.Intn(len(names))]
		case len(keys) > 0:
			i := f.r.Intn(len(keys))
			vals[i] = f.change(vals[i])
		}
		for i := range keys {
			keys[i] += ":" + vals[i]
		}
		return "{" + strings.Join(keys, ",") + "}"
	}
	if strings.HasPrefix(v, `"`) && len(v) > 3 && f.r.Intn(3) == 0 {
		b := []byte(v)
		i := 1 + f.r.Intn(len(b)-2)
		switch f.r.Intn(3) {
		case 0:
			b[i] = "0123456789abcdefABCDEFxz g-\"\\"[f.r.Intn(28)]
		case 1:
			b = append(b[:i], b[i+1:]...)
		case 2:
			b = append(b[:i], append([]byte{b[i]}, b[i:]...)...)
		}
		return string(b)
	}
	return f.odd()
}

func (f *requestFuzz) request(id int) string {
	q := f.reqs[f.r.Intn(len(f.reqs))]
	params := q[1]
	for range f.r.Intn(4) {
		params = f.change(params)
	}
	method, version, rid := `"`+q[0]+`"`, `"2.0"`, fmt.Sprint(id)
	switch f.r.Intn(60) {
	case 0:
		method = f.odd()
	case 1:
		version = f.odd()
	case 2:
		rid = f.odd()
	case 3:
		method = `"` + f.reqs[f.r.Intn(len(f.reqs))][0] + `"`
	case 4:
		return fmt.Sprintf(`{"jsonrpc":%s,"method":%s,"params":%s}`, version, method, params)
	}
	return fmt.Sprintf(`{"jsonrpc":%s,"id":%s,"method":%s,"params":%s}`, version, rid, method, params)
}

func (f *requestFuzz) body() string {
	n := 1
	if f.r.Intn(6) == 0 {
		n = 1 + f.r.Intn(7)
	}
	var parts []string
	for i := range n {
		parts = append(parts, f.request(i+1))
	}
	body := parts[0]
	if n > 1 {
		body = "[" + strings.Join(parts, ",") + "]"
	}
	if f.r.Intn(12) == 0 {
		b := []byte(body)
		for range 1 + f.r.Intn(3) {
			i := f.r.Intn(len(b))
			switch f.r.Intn(3) {
			case 0:
				b[i] = byte(f.r.Intn(256))
			case 1:
				b = append(b[:i], b[i+1:]...)
			case 2:
				b = append(b[:i], append([]byte{"{}[],:\"0\\ \n"[f.r.Intn(11)]}, b[i:]...)...)
			}
			if len(b) == 0 {
				return ""
			}
		}
		return string(b)
	}
	return body
}

type rpcReply struct {
	Jsonrpc string
	ID      json.RawMessage
	Result  json.RawMessage
	Error   *struct {
		Code    int
		Message string
	}
}

func fuzzGateway(g *worldGateway, n int, counts map[string]int, fail func(string, ...any)) {
	names, _ := g.answers()
	f := &requestFuzz{r: rand.New(rand.NewSource(g.w.seed*17 + int64(len(g.upstream))))}
	seen := map[string]bool{}
	var collect func(v string)
	collect = func(v string) {
		if !seen[v] && len(v) < 400 {
			seen[v] = true
			f.pool = append(f.pool, v)
		}
		var arr []json.RawMessage
		var obj map[string]json.RawMessage
		if json.Unmarshal([]byte(v), &arr) == nil {
			for _, a := range arr {
				collect(string(a))
			}
		} else if json.Unmarshal([]byte(v), &obj) == nil {
			for _, a := range obj {
				collect(string(a))
			}
		}
	}
	for _, k := range names {
		i := strings.IndexByte(k, '[')
		f.reqs = append(f.reqs, [2]string{k[:i], k[i:]})
		collect(k[i:])
		if strings.HasPrefix(k, "zeno_read") && f.r.Intn(3) == 0 {
			f.reqs = append(f.reqs, [2]string{"zeno_getProof", `[1,["` + strings.Repeat("ab", 32) + `"],"latest"]`}, [2]string{"zeno_getStateAt", `[1,"` + strings.Repeat("cd", 32) + `"]`},
				[2]string{"zeno_simulate", `[1,{"kind":"CallL2","sender":"z1qqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqsggv2f","targetContract":"` + strings.Repeat("00", 32) + `","payload":"","plasmaLimit":"1000"}]`}, [2]string{"zeno_subscribe", `["heads",1]`})
		}
	}
	send := func(body string) *httptest.ResponseRecorder {
		req := httptest.NewRequest("POST", "/", strings.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		rec := httptest.NewRecorder()
		g.ServeHTTP(rec, req)
		return rec
	}
	var before, after runtime.MemStats
	for i := range n {
		body := f.body()
		if len(body) == 0 {
			continue
		}
		watch := i%16 == 0
		if watch {
			runtime.ReadMemStats(&before)
		}
		began := time.Now()
		rec := send(body)
		took := time.Since(began)
		if watch {
			runtime.ReadMemStats(&after)
			if a := after.TotalAlloc - before.TotalAlloc; a > f.most {
				f.most, f.what[1] = a, body
			}
		}
		if took > f.slow {
			f.slow, f.what[0] = took, body
		}
		out := rec.Body.Bytes()
		bad := func(why string) { fail("fuzz: %s\nrequest %.900q\nanswer %.900q\n%s", why, body, out, g.tail(4)) }
		if rec.Code == http.StatusNoContent {
			counts["fuzz: no answer"]++
			continue
		}
		if rec.Code == http.StatusRequestEntityTooLarge && len(body) > 1<<20 {
			counts["fuzz: too large"]++
			continue
		}
		if rec.Code != http.StatusOK {
			bad(fmt.Sprintf("status %d", rec.Code))
		}
		if !json.Valid(out) {
			bad("not JSON")
		}
		if utf8.ValidString(body) && !utf8.Valid(out) {
			bad("not UTF-8")
		}
		var rs []rpcReply
		if bytes.HasPrefix(out, []byte("[")) {
			if json.Unmarshal(out, &rs) != nil {
				bad("not a list of replies")
			}
		} else {
			var r rpcReply
			if json.Unmarshal(out, &r) != nil {
				bad("not a reply")
			}
			rs = []rpcReply{r}
		}
		for _, r := range rs {
			switch {
			case r.Jsonrpc != "2.0" || r.ID == nil || strings.ContainsAny(string(r.ID[:1]), "[{tf") || (r.Error == nil) == (r.Result == nil):
				bad("not the form of a reply")
			case r.Error == nil:
				counts["fuzz: results"]++
			case r.Error.Code == -32603:
				bad("an internal error")
			default:
				counts[fmt.Sprintf("fuzz: errors %d", r.Error.Code)]++
			}
		}
		if again := send(body); again.Code != rec.Code || !bytes.Equal(again.Body.Bytes(), out) {
			bad(fmt.Sprintf("another answer the second time: %.300q", again.Body.String()))
		}
	}
	counts["fuzz: requests"] += n
	if f.slow > 5*time.Second || f.most > 256<<20 {
		g.w.t.Logf("world %d: slowest %v %.300q; most memory %d KB %.300q", g.w.seed, f.slow, f.what[0], f.most>>10, f.what[1])
	}
	if s := int(f.slow / time.Millisecond); s > counts["fuzz: slowest, ms"] {
		counts["fuzz: slowest, ms"] = s
	}
	if m := int(f.most >> 10); m > counts["fuzz: most memory for one request, KB"] {
		counts["fuzz: most memory for one request, KB"] = m
	}
}
