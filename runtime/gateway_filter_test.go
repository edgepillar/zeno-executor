package runtime

import (
	"encoding/json"
	"fmt"
	"math/rand"
	"slices"
	"strings"
)

// filteredItem is what the filters look at in an item of a list.
type filteredItem struct {
	BatchID          u64s
	GlobalInputIndex u64s
	InputIndex       u64s
	EventIndex       int
	OutboxIndex      int
	Sender           string
	InputKind        int
	ContractID       string
	Topics           []string
	Recipient        *string
	Receipt          struct{ ContractID, Status string }
}

func (it filteredItem) key() string {
	return fmt.Sprintf("%d/%d/%d/%d/%d", it.BatchID, it.GlobalInputIndex, it.InputIndex, it.EventIndex, it.OutboxIndex)
}

// filterGateway asks for lists under random filters and compares them with what the test itself
// takes out of the whole list. It says which filter of n fails.
func filterGateway(g *worldGateway, n int, counts map[string]int, fail func(string, ...any)) {
	r := rand.New(rand.NewSource(g.w.seed*13 + int64(len(g.upstream))))
	top := "pending"
	if g.upstream != "" {
		top = "latest"
	}
	pages := func(method, filter string, limit int) (out []filteredItem) {
		cursor := ""
		for {
			f := filter
			if limit > 0 {
				f += fmt.Sprintf(`,"limit":%d`, limit)
			}
			if cursor != "" {
				f += `,"cursor":"` + cursor + `"`
			}
			var a struct {
				Result *struct {
					Items      []filteredItem
					NextCursor *string
				}
			}
			raw := call(g, method, "["+f+"}]")
			if err := json.Unmarshal([]byte(raw), &a); err != nil || a.Result == nil {
				fail("%s%s}: %.400s", method, f, raw)
			}
			if limit > 0 && len(a.Result.Items) > limit {
				fail("%s%s}: %d items", method, f, len(a.Result.Items))
			}
			out = append(out, a.Result.Items...)
			if a.Result.NextCursor == nil {
				return out
			}
			cursor = *a.Result.NextCursor
		}
	}
	whole := map[string][]filteredItem{}
	methods := []string{"zeno_getInputs", "zeno_getEvents", "zeno_getOutbox"}
	for _, m := range methods {
		whole[m] = pages(m, `{"domainId":1,"toBatch":"`+top+`"`, 0)
	}
	batches := uint64(0)
	var contracts, senders, topics, recipients []string
	add := func(to *[]string, v string) {
		if v != "" && !slices.Contains(*to, v) {
			*to = append(*to, v)
		}
	}
	// The first input that deployed each contract.
	deployed := map[string]filteredItem{}
	for _, it := range whole["zeno_getInputs"] {
		batches = max(batches, uint64(it.BatchID)+1)
		add(&contracts, it.Receipt.ContractID)
		add(&senders, it.Sender)
	}
	for _, it := range whole["zeno_getEvents"] {
		add(&contracts, it.ContractID)
		for _, t := range it.Topics {
			add(&topics, t)
		}
	}
	for _, it := range whole["zeno_getOutbox"] {
		if it.Recipient != nil {
			add(&recipients, *it.Recipient)
		}
	}
	deployer := strings.Repeat("00", 32)
	for _, v := range []*[]string{&contracts, &topics} {
		*v = append(*v, deployer, strings.Repeat("ab", 32))
	}
	for _, it := range slices.Backward(whole["zeno_getInputs"]) {
		c := it.Receipt.ContractID
		if _, ok := deployed[c]; !ok && it.InputKind != 0 && it.InputKind != 1 && it.Receipt.Status == "SUCCESS" {
			deployed[c] = it
		}
	}
	pick := func(v []string) string { return v[r.Intn(len(v))] }
	// The list of contracts by deployer carries no proof, so it is compared as well.
	for _, tag := range []string{top, "latest", "finalized"} {
		var h struct {
			Result struct{ Pending, Latest, Finalized *loadHead }
		}
		_ = json.Unmarshal([]byte(call(g, "zeno_getHead", "[1]")), &h)
		at := map[string]*loadHead{"pending": h.Result.Pending, "latest": h.Result.Latest, "finalized": h.Result.Finalized}[tag]
		if at == nil {
			continue
		}
		for _, sender := range append(slices.Clone(senders), "z1qqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqsggv2f") {
			var want, got []string
			for _, it := range whole["zeno_getInputs"] {
				c := it.Receipt.ContractID
				if d, ok := deployed[c]; ok && d.GlobalInputIndex == it.GlobalInputIndex && it.Sender == sender && it.BatchID <= at.BatchID {
					want = append(want, fmt.Sprintf("%s %d %d", c, it.GlobalInputIndex, it.BatchID))
				}
			}
			var a struct {
				Result struct {
					Result struct {
						Contracts []struct {
							ContractID                string
							GlobalInputIndex, BatchID u64s
						}
					}
				}
			}
			raw := call(g, "zeno_read", fmt.Sprintf(`[1,"contractsByDeployer",{"address":"%s"},"%s"]`, sender, tag))
			if err := json.Unmarshal([]byte(raw), &a); err != nil {
				fail("%v: %.300s", err, raw)
			}
			for _, c := range a.Result.Result.Contracts {
				got = append(got, fmt.Sprintf("%s %d %d", c.ContractID, c.GlobalInputIndex, c.BatchID))
			}
			if !slices.Equal(got, want) {
				fail("contractsByDeployer %s at %s\n has %v\nwant %v\n%.300s", sender, tag, got, want, raw)
			}
			counts["filter: contractsByDeployer"]++
			if len(want) > 0 {
				counts["filter: contractsByDeployer, not empty"]++
			}
		}
	}
	for range n {
		m := methods[r.Intn(3)]
		f := `{"domainId":1`
		from, to := uint64(0), batches
		if r.Intn(2) == 0 {
			from = uint64(r.Intn(int(batches) + 1))
			f += fmt.Sprintf(`,"fromBatch":"%d"`, from)
		}
		if r.Intn(2) == 0 && from < batches {
			to = from + uint64(r.Intn(int(batches-from)))
			f += fmt.Sprintf(`,"toBatch":"%d"`, to)
		} else {
			f += `,"toBatch":"` + top + `"`
		}
		keep := []func(filteredItem) bool{func(it filteredItem) bool { return uint64(it.BatchID) >= from && uint64(it.BatchID) <= to }}
		if m != "zeno_getOutbox" && r.Intn(2) == 0 {
			c := pick(contracts)
			f += `,"contractId":"` + c + `"`
			if m == "zeno_getEvents" {
				keep = append(keep, func(it filteredItem) bool { return it.ContractID == c })
			} else {
				d, ok := deployed[c]
				keep = append(keep, func(it filteredItem) bool {
					return ok && uint64(d.BatchID) <= to && it.Receipt.ContractID == c && it.GlobalInputIndex >= d.GlobalInputIndex
				})
			}
		}
		if m == "zeno_getInputs" && r.Intn(3) == 0 && len(senders) > 0 {
			s := pick(senders)
			f += `,"sender":"` + s + `"`
			keep = append(keep, func(it filteredItem) bool { return it.Sender == s })
		}
		if m == "zeno_getInputs" && r.Intn(3) == 0 {
			k := r.Intn(9)
			f += fmt.Sprintf(`,"inputKind":%d`, k)
			keep = append(keep, func(it filteredItem) bool { return it.InputKind == k })
		}
		if m == "zeno_getEvents" && r.Intn(2) == 0 {
			want := make([]*string, r.Intn(5))
			parts := make([]string, len(want))
			for i := range want {
				parts[i] = "null"
				if r.Intn(2) == 0 {
					t := pick(topics)
					want[i], parts[i] = &t, `"`+t+`"`
				}
			}
			f += `,"topics":[` + strings.Join(parts, ",") + "]"
			keep = append(keep, func(it filteredItem) bool {
				for i, w := range want {
					if w != nil && (i >= len(it.Topics) || it.Topics[i] != *w) {
						return false
					}
				}
				return true
			})
		}
		if m == "zeno_getOutbox" && r.Intn(2) == 0 && len(recipients) > 0 {
			a := pick(recipients)
			f += `,"recipient":"` + a + `"`
			keep = append(keep, func(it filteredItem) bool { return it.Recipient != nil && *it.Recipient == a })
		}
		var want []string
		for _, it := range whole[m] {
			if !slices.ContainsFunc(keep, func(k func(filteredItem) bool) bool { return !k(it) }) {
				want = append(want, it.key())
			}
		}
		limit := 0
		if r.Intn(2) == 0 {
			limit = 1 + r.Intn(9)
		}
		var got []string
		for _, it := range pages(m, f, limit) {
			got = append(got, it.key())
		}
		if !slices.Equal(got, want) {
			fail("%s%s} limit %d\n has %v\nwant %v", m, f, limit, got, want)
		}
		counts["filter: "+m]++
		if len(want) > 0 {
			counts["filter: "+m+", not empty"]++
		}
	}
}
