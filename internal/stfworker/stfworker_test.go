package stfworker

import (
	"encoding/binary"
	"errors"
	"io"
	"net"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/zenon-network/go-zenon/common/types"

	"github.com/Zeno-L2/zeno-executor/internal/codec"
	"github.com/Zeno-L2/zeno-executor/internal/ledger"
	"github.com/Zeno-L2/zeno-executor/internal/workerproc"
)

// peer answers one frame with the frames in reply and closes.
func peer(t *testing.T, reply ...[]byte) *Worker {
	t.Helper()
	ours, theirs := net.Pipe()
	go func() {
		defer theirs.Close()
		var head [4]byte
		if _, err := io.ReadFull(theirs, head[:]); err != nil {
			return
		}
		if _, err := io.CopyN(io.Discard, theirs, int64(binary.BigEndian.Uint32(head[:]))); err != nil {
			return
		}
		for _, f := range reply {
			_, _ = theirs.Write(f)
		}
	}()
	t.Cleanup(func() { ours.Close() })
	return &Worker{conn: ours}
}

func frame(k kind, parts ...[]byte) []byte {
	body := join(append([][]byte{{byte(k)}}, parts...)...)
	return append(u32(uint32(len(body))), body...)
}

func TestAccept(t *testing.T) {
	root := types.Hash{1}
	fail := func(why byte) []byte { return frame(kindFailed, []byte{why}, sized([]byte("because"))) }
	for _, tc := range []struct {
		name  string
		reply [][]byte
		want  error // nil: accepted
	}{
		{"accepted", [][]byte{frame(kindAccepted, root[:])}, nil},
		{"after progress", [][]byte{frame(kindProgress), frame(kindProgress), frame(kindAccepted, root[:])}, nil},
		{"another root", [][]byte{frame(kindAccepted, make([]byte, 32))}, ErrFault},
		{"a root it does not hold", [][]byte{fail(1)}, ErrFault},
		{"refused", [][]byte{fail(2)}, ErrFault},
		{"halted", [][]byte{fail(3)}, ErrFault},
		{"the state cannot be written", [][]byte{fail(4)}, ErrGone},
		{"closed", nil, ErrGone},
		{"cut", [][]byte{frame(kindAccepted, root[:])[:20]}, ErrGone},
		{"short", [][]byte{frame(kindAccepted, root[:31])}, ErrFault},
		{"long", [][]byte{frame(kindAccepted, root[:], []byte{0})}, ErrFault},
		{"another kind", [][]byte{frame(kindHello)}, ErrFault},
		{"empty", [][]byte{u32(0)}, ErrFault},
		{"too long", [][]byte{u32(maxFrame + 1)}, ErrFault},
		{"progress with a payload", [][]byte{frame(kindProgress, []byte{0})}, ErrFault},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w := peer(t, tc.reply...)
			steps := 0
			w.onProgress = func() { steps++ }
			err := w.Accept(root)
			if !errors.Is(err, tc.want) || (tc.want == nil) != (err == nil) {
				t.Fatalf("Accept = %v, want %v", err, tc.want)
			}
			if tc.want == ErrFault && errors.Is(err, ErrGone) {
				t.Fatalf("Accept = %v is both a fault and a worker that is gone", err)
			}
			if tc.name == "after progress" && steps != 2 {
				t.Fatalf("%d steps, want 2", steps)
			}
			if err != nil {
				if again := w.Accept(root); !errors.Is(again, ErrGone) {
					t.Fatalf("a call after a failure = %v, want ErrGone", again)
				}
			}
		})
	}
}

// TestStartOfAProcessThatEnds starts programs that end before they say
// Hello, which this side has to notice.
func TestStartOfAProcessThatEnds(t *testing.T) {
	script := func(text string) string {
		name := filepath.Join(t.TempDir(), "program")
		if err := os.WriteFile(name, []byte("#!/bin/sh\n"+text+"\n"), 0o755); err != nil {
			t.Fatal(err)
		}
		return name
	}
	for _, tc := range []struct {
		name, program string
		want          error
	}{
		{"at once", script("exit 1"), ErrGone},
		{"after a while", script("sleep 0.3"), ErrGone},
		{"refusing", script("exit 78"), ErrRefused},
		{"not there", "/no/such/program", ErrRefused},
		{"not to be run", "/dev/null", ErrRefused},
	} {
		done := make(chan error, 1)
		go func() {
			_, err := Start(Config{Binary: tc.program, NetworkName: "testnet", Directory: t.TempDir()})
			done <- err
		}()
		select {
		case err := <-done:
			if !errors.Is(err, tc.want) || errors.Is(err, ErrFault) || errors.Is(err, ErrGone) && errors.Is(err, ErrRefused) {
				t.Errorf("%s: Start = %v, want %v", tc.name, err, tc.want)
			}
		case <-time.After(20 * time.Second):
			t.Fatalf("%s: Start does not return", tc.name)
		}
	}
}

// script answers the frames this side sends with one list of frames each,
// and notes what came until the channel closes. Unlike peer it keeps it open.
func script(t *testing.T, answers ...[][]byte) (*Worker, <-chan []byte) {
	t.Helper()
	ours, theirs := net.Pipe()
	got := make(chan []byte, 8)
	go func() {
		defer close(got)
		defer theirs.Close()
		for n := 0; ; n++ {
			var head [4]byte
			if _, err := io.ReadFull(theirs, head[:]); err != nil {
				return
			}
			body := make([]byte, binary.BigEndian.Uint32(head[:]))
			if _, err := io.ReadFull(theirs, body); err != nil {
				return
			}
			got <- body
			if n < len(answers) {
				for _, f := range answers[n] {
					if _, err := theirs.Write(f); err != nil {
						return
					}
				}
			}
		}
	}()
	t.Cleanup(func() { ours.Close() })
	return &Worker{conn: ours}, got
}

// TestNoCallAfterAFault has an STF worker that would go on after it said
// something wrong. This side must not.
func TestNoCallAfterAFault(t *testing.T) {
	root := types.Hash{1}
	accepted := frame(kindAccepted, root[:])
	for name, first := range map[string][]byte{
		"another root":    frame(kindAccepted, make([]byte, 32)),
		"another kind":    frame(kindHello),
		"a halt":          frame(kindFailed, []byte{3}, sized([]byte("because"))),
		"unavailable":     {0, 0, 0, 6, 0x8A, 4, 0, 0, 0, 0},
		"an empty frame":  u32(0),
		"a frame too big": u32(2<<20 + 1),
	} {
		w, _ := script(t, [][]byte{first}, [][]byte{accepted})
		if err := w.Accept(root); err == nil {
			t.Errorf("%s: accepted", name)
		}
		if err := w.Accept(root); !errors.Is(err, ErrGone) {
			t.Errorf("%s: the next call = %v, want ErrGone", name, err)
		}
	}
	// A Progress frame as it is on the wire, and the largest frame there is.
	w, _ := script(t, [][]byte{{0, 0, 0, 1, 0x8B}, accepted}, [][]byte{frame(kindFailed, []byte{3}, sized(make([]byte, 2<<20-6)))})
	if err := w.Accept(root); err != nil {
		t.Errorf("after progress: %v", err)
	}
	if err := w.Accept(root); !errors.Is(err, ErrFault) || !strings.Contains(err.Error(), "failure 3") {
		t.Errorf("a failure as long as a frame can be = %.80v", err)
	}
	// A failure whose text is cut is no failure an STF worker sends.
	w, _ = script(t, [][]byte{frame(kindFailed, []byte{4}, u32(9))})
	if err := w.Accept(root); !errors.Is(err, ErrFault) {
		t.Errorf("a failure cut short = %v, want ErrFault", err)
	}
}

// answerTo is what an STF worker says about in when it does nothing: the
// frames of one input.
func answerTo(t *testing.T, in ledger.Input, witnesses ...[]byte) [][]byte {
	t.Helper()
	result, err := codec.ExecutionResult{Version: codec.ExecutionResultVersion, GlobalInputIndex: in.Ctx.GlobalInputIndex}.Encode(in.Ctx.RuntimeConfig)
	if err != nil {
		t.Fatal(err)
	}
	receipt, err := codec.Receipt{Version: codec.ReceiptVersion, InputIndex: in.Ctx.GlobalInputIndex}.Encode()
	if err != nil {
		t.Fatal(err)
	}
	index := u64(in.Ctx.GlobalInputIndex)
	out := [][]byte{frame(kindResult, index, sized(result), sized(receipt))}
	for _, w := range witnesses {
		out = append(out, frame(kindWitness, w))
	}
	return append(out, frame(kindInputEnd, index, u32(uint32(len(witnesses)))))
}

func TestInput(t *testing.T) {
	momentum := types.Hash{0xAA}
	in := ledger.Input{Payload: []byte{1, 2}}
	in.Ctx.GlobalInputIndex, in.Ctx.MomentumHash, in.Ctx.RuntimeConfig = 7, momentum, codec.Phase1RuntimeConfig()
	usual := answerTo(t, in)
	other := in
	other.Ctx.GlobalInputIndex = 8
	with := func(change func(a [][]byte)) [][]byte {
		a := slices.Clone(usual)
		change(a)
		return a
	}
	for _, tc := range []struct {
		name   string
		answer [][]byte
		want   string // part of the error, empty for none
	}{
		{"right", usual, ""},
		{"the result of another input", with(func(a [][]byte) { a[0] = answerTo(t, other)[0] }), "is for input 8, ends as input 7"},
		{"the end of another input", with(func(a [][]byte) { a[1] = answerTo(t, other)[1] }), "is for input 7, ends as input 8"},
		{"another input", answerTo(t, other), "is for input 8, ends as input 8"},
		{"a witness that is not counted", with(func(a [][]byte) { a[1] = frame(kindInputEnd, u64(7), u32(1)) }), "holds 0 of 1 witness"},
		{"no result", usual[1:], "want 0x83"},
		{"no end", [][]byte{usual[0], usual[0]}, "want 0x85"},
		{"a witness that does not decode", answerTo(t, in, []byte{1}), "does not decode"},
		{"a result cut short", with(func(a [][]byte) { a[0] = frame(kindResult, u64(7), u32(2), []byte{0}) }), "another length"},
		{"an end cut short", with(func(a [][]byte) { a[1] = frame(kindInputEnd, u64(7), []byte{0, 0, 0}) }), "another length"},
	} {
		w, _ := script(t, tc.answer)
		out, err := w.Input(in, nil)
		if tc.want == "" {
			if err != nil || out.Record.GlobalInputIndex != 7 || out.Receipt.InputIndex != 7 {
				t.Errorf("%s: Input = %+v, %v", tc.name, out, err)
			}
		} else if !errors.Is(err, ErrFault) || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("%s: Input = %v, want a fault with %q", tc.name, err, tc.want)
		}
	}
}

// TestInputCaps has the STF worker ask for caps.
func TestInputCaps(t *testing.T) {
	momentum := types.Hash{0xAA}
	in := ledger.Input{Payload: []byte{1, 2}}
	in.Ctx.GlobalInputIndex, in.Ctx.MomentumHash, in.Ctx.RuntimeConfig = 7, momentum, codec.Phase1RuntimeConfig()
	ask := func(at types.Hash, count, assets int) [][]byte {
		return [][]byte{frame(kindL1Request, at[:], []byte{0, byte(count)}, make([]byte, 32*assets))}
	}
	away := errors.New("the node is away")
	caps := func(n int) ledger.CapRead { return ledger.CapRead{Caps: make([]ledger.CapProof, n)} }
	for _, tc := range []struct {
		name    string
		request [][]byte
		answer  ledger.CapRead
		err     error
		want    string // part of the error, empty for none
		sent    byte   // the kind of the frame that answers the request, 0 for none
	}{
		{"one asset", ask(momentum, 1, 1), caps(1), nil, "", 0x04},
		{"as many assets as a batch can have", ask(momentum, 16, 16), caps(16), nil, "", 0x04},
		{"no asset", ask(momentum, 0, 0), caps(0), nil, "an L1 read of 0 assets", 0},
		{"too many assets", ask(momentum, 17, 17), caps(17), nil, "an L1 read of 17 assets", 0},
		{"fewer assets than it says", ask(momentum, 2, 1), caps(2), nil, "another length", 0},
		{"another momentum", ask(types.Hash{1}, 1, 1), caps(1), nil, "an L1 read at momentum", 0},
		{"L1 cannot be read", ask(momentum, 1, 1), caps(1), away, "the node is away", 0x05},
		{"caps are missing", ask(momentum, 2, 2), caps(1), nil, "1 caps for 2 assets", 0x05},
	} {
		w, got := script(t, tc.request, answerTo(t, in), answerTo(t, in))
		out, err := w.Input(in, func(assets []codec.AssetID) (ledger.CapRead, error) { return tc.answer, tc.err })
		<-got // the Input frame
		if tc.want == "" {
			if err != nil || len(out.Caps) == 0 {
				t.Errorf("%s: Input = %+v, %v", tc.name, out, err)
			}
		} else {
			if err == nil || !strings.Contains(err.Error(), tc.want) || errors.Is(err, tc.err) != (tc.err != nil) {
				t.Errorf("%s: Input = %v, want %q", tc.name, err, tc.want)
			}
			if _, err := w.Input(in, nil); !errors.Is(err, ErrGone) {
				t.Errorf("%s: the next call = %v, want ErrGone", tc.name, err)
			}
		}
		_ = w.conn.Close()
		sent := byte(0)
		if f, ok := <-got; ok {
			sent = f[0]
		}
		if sent != tc.sent {
			t.Errorf("%s: the answer to the request is frame 0x%02x, want 0x%02x", tc.name, sent, tc.sent)
		}
	}
}

func TestEnd(t *testing.T) {
	result := func(flows int) []byte {
		b := append(make([]byte, 3*32), u32(uint32(flows))...)
		return append(b, make([]byte, flows*3*32+2*32)...)
	}
	right := result(2)
	right[0], right[len(right)-1] = 1, 2
	w, _ := script(t, [][]byte{frame(kindBatchResult, right)}, [][]byte{frame(kindBatchResult, result(16))})
	if got, err := w.End(9); err != nil || got.PostStateRoot != (types.Hash{1}) || got.InputChain != (types.Hash{31: 2}) || len(got.AssetFlow) != 2 {
		t.Errorf("End = %+v, %v", got, err)
	}
	if got, err := w.End(9); err != nil || len(got.AssetFlow) != 16 {
		t.Errorf("End with 16 assets = %+v, %v", got, err)
	}
	wrong := [][]byte{result(17), append(result(0), 0)}
	for n := range right {
		wrong = append(wrong, right[:n])
	}
	for _, b := range wrong {
		w, _ := script(t, [][]byte{frame(kindBatchResult, b)})
		if _, err := w.End(9); !errors.Is(err, ErrFault) {
			t.Errorf("End with %d bytes = %v, want ErrFault", len(b), err)
		}
	}
}

// TestWriteToAnSTFWorkerThatEnded hears why the STF worker ended, when it
// said so and then no longer read.
func TestWriteToAnSTFWorkerThatEnded(t *testing.T) {
	root := types.Hash{1}
	for _, tc := range []struct {
		name string
		said []byte
		want error
	}{
		{"a halt", frame(kindFailed, []byte{3}, sized([]byte("because"))), ErrFault},
		{"nothing", nil, ErrGone},
		{"something else", frame(kindAccepted, root[:]), ErrGone},
	} {
		ours, theirs, err := workerproc.Socketpair()
		if err != nil {
			t.Fatal(err)
		}
		_, werr := theirs.Write(tc.said)
		if err := errors.Join(werr, theirs.Close()); err != nil {
			t.Fatal(err)
		}
		conn, err := net.FileConn(ours)
		if err != nil {
			t.Fatal(err)
		}
		w := &Worker{conn: conn}
		if err := w.Begin(1, root, types.Address{}, root); !errors.Is(err, tc.want) || errors.Is(err, ErrFault) != (tc.want == ErrFault) {
			t.Errorf("%s: Begin = %v, want %v", tc.name, err, tc.want)
		}
		_, _ = conn.Close(), ours.Close()
	}
}

// TestStartEndsAnSTFWorkerItCannotUse has a program that answers Open with
// something else and would run on.
func TestStartEndsAnSTFWorkerItCannotUse(t *testing.T) {
	dir := t.TempDir()
	answer, pid, program := filepath.Join(dir, "answer"), filepath.Join(dir, "pid"), filepath.Join(dir, "program")
	script := "#!/bin/sh\necho $$ > '" + pid + "'\n/bin/cat '" + answer + "' >&3\nexec /bin/cat <&3 >/dev/null\n"
	if err := errors.Join(os.WriteFile(answer, frame(kindAccepted, make([]byte, 32)), 0o600), os.WriteFile(program, []byte(script), 0o755)); err != nil {
		t.Fatal(err)
	}
	if _, err := Start(Config{Binary: program, NetworkName: "testnet", Directory: dir}); !errors.Is(err, ErrFault) {
		t.Fatalf("Start = %v, want ErrFault", err)
	}
	text, err := os.ReadFile(pid)
	if err != nil {
		t.Fatal(err)
	}
	id, err := strconv.Atoi(strings.TrimSpace(string(text)))
	if err != nil {
		t.Fatal(err)
	}
	if err := syscall.Kill(id, 0); !errors.Is(err, syscall.ESRCH) {
		t.Fatalf("process %d after Start: %v, want none", id, err)
	}
}

// TestCloseOfAnSTFWorkerThatStays ends an STF worker that does not notice
// that its channel is closed.
func TestCloseOfAnSTFWorkerThatStays(t *testing.T) {
	t.Parallel()
	hello := filepath.Join(t.TempDir(), "hello")
	if err := os.WriteFile(hello, frame(kindHello, sized([]byte("r1")), make([]byte, 64)), 0o600); err != nil {
		t.Fatal(err)
	}
	program := filepath.Join(t.TempDir(), "program")
	if err := os.WriteFile(program, []byte("#!/bin/sh\n/bin/cat '"+hello+"' >&3\nexec /bin/sleep 60\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	w, err := Start(Config{Binary: program, NetworkName: "testnet", Directory: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	if w.Hello().Revision != "r1" {
		t.Errorf("Hello = %+v", w.Hello())
	}
	start := time.Now()
	w.Close()
	select {
	case <-w.Exited():
	default:
		t.Fatal("it runs after Close")
	}
	if took := time.Since(start); took < closeWait/2 || took > 6*closeWait {
		t.Errorf("Close took %s", took)
	}
	w.Close()
}
