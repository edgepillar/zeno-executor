// Package stfworker is the domain worker's side of the STF worker
// boundary: it starts the process that runs contracts and holds the
// domain's state, and asks it to apply batches. The boundary is the one
// zeno-docs decided in research/proving/R13-stf-worker-boundary.md and
// states in phase-2/EXECUTOR.md §3, with the frames of zeno-wasm-worker
// (github.com/edgepillar/zeno-wasm-instrument, worker/src/session.rs).
//
// A batch is a session. Begin names the root it starts from, each Input
// is answered with everything the bundle needs about it, and End names
// its last input. The state after the batch is then a pending root of
// the STF worker. Accept makes one durable and drops every root that is
// not built on it.
package stfworker

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net"
	"os"
	"os/exec"
	"time"

	"github.com/zenon-network/go-zenon/common/types"

	"github.com/Zeno-L2/zeno-executor/internal/codec"
	"github.com/Zeno-L2/zeno-executor/internal/ledger"
	"github.com/Zeno-L2/zeno-executor/internal/workerproc"
)

type kind byte

const (
	kindOpen          kind = 0x01
	kindBegin         kind = 0x02
	kindInput         kind = 0x03
	kindL1Read        kind = 0x04
	kindL1Unavailable kind = 0x05
	kindEnd           kind = 0x06
	kindAccept        kind = 0x07

	kindHello       kind = 0x81
	kindL1Request   kind = 0x82
	kindResult      kind = 0x83
	kindWitness     kind = 0x84
	kindInputEnd    kind = 0x85
	kindBatchResult kind = 0x86
	kindAccepted    kind = 0x87
	kindFailed      kind = 0x8A
	kindProgress    kind = 0x8B
)

const (
	// maxFrame bounds a frame in either direction: no frame carries
	// more than one item of 1 MiB.
	maxFrame = 2 << 20
	// maxWitnessBytes bounds the witness set of one input, which comes in
	// one frame per entry. It is the ceiling on a stored bundle.
	maxWitnessBytes = 1 << 30

	// failedUnavailable is the one kind of Failed that a new STF worker
	// may not run into again: L1 could not be read, or the state could
	// not be written.
	failedUnavailable = 4
)

var (
	// ErrGone reports that the STF worker ended. The domain worker treats
	// it as its own failure and exits, and the supervisor's restart rules
	// apply to the pair. It is not a halt.
	ErrGone = errors.New("stfworker: the STF worker is gone")
	// ErrFault is a consistency fault: the STF worker reported a batch it
	// cannot apply or a root it does not hold, or it answered what this
	// side does not understand. Another start would not change that.
	ErrFault = errors.New("stfworker: consistency fault")
	// ErrRefused reports an STF worker that cannot be started with this
	// configuration: there is no such program, or it refuses the network
	// or the state it finds.
	ErrRefused = errors.New("stfworker: refused")
)

// exitRefused is the STF worker's exit status for what it refuses.
const exitRefused = 78

// Config starts one STF worker.
type Config struct {
	Binary      string // absolute path
	DomainID    uint32
	NetworkName string
	Directory   string // the domain's state/, which only the STF worker opens
	// OnProgress, when set, is called while Start or Accept waits for the
	// STF worker to load or write a large state, after about every 8 MiB.
	OnProgress func()
}

// Hello is what the STF worker says about itself and its state.
type Hello struct {
	Revision string
	Genesis  types.Hash
	Anchor   types.Hash // the durable root
}

// Worker is a running STF worker. It is not safe for concurrent use.
type Worker struct {
	conn   io.ReadWriteCloser
	cmd    *exec.Cmd
	exited chan struct{} // closed once the process has ended
	hello  Hello
	gone   error

	onProgress func()
}

// Start starts the STF worker as a child of this process and waits for
// its Hello. The child inherits the uid, the session, the cgroup and the
// network namespace, so the limits of the domain worker cover both.
func Start(cfg Config) (*Worker, error) {
	ours, theirs, err := workerproc.Socketpair()
	if err != nil {
		return nil, fmt.Errorf("stfworker: %w", err)
	}
	conn, err := net.FileConn(ours)
	_ = ours.Close()
	if err != nil {
		_ = theirs.Close()
		return nil, fmt.Errorf("stfworker: %w", err)
	}
	cmd := &exec.Cmd{
		Path:       cfg.Binary,
		Args:       []string{cfg.Binary},
		Env:        []string{},
		Dir:        "/",
		Stdout:     os.Stdout,
		Stderr:     os.Stderr,
		ExtraFiles: []*os.File{theirs},
	}
	err = cmd.Start()
	// As long as this process holds the STF worker's end too, it does not
	// hear of its end.
	_ = theirs.Close()
	if err != nil {
		_ = conn.Close()
		if errors.Is(err, fs.ErrNotExist) || errors.Is(err, fs.ErrPermission) {
			return nil, fmt.Errorf("%w: start: %w", ErrRefused, err)
		}
		return nil, fmt.Errorf("stfworker: start: %w", err)
	}
	w := &Worker{conn: conn, cmd: cmd, exited: make(chan struct{}), onProgress: cfg.OnProgress}
	go func() {
		_ = cmd.Wait()
		close(w.exited)
	}()
	if err := w.open(cfg); err != nil {
		w.Close()
		if errors.Is(err, ErrGone) && cmd.ProcessState.ExitCode() == exitRefused {
			return nil, fmt.Errorf("%w: %s says why in the log", ErrRefused, cfg.Binary)
		}
		return nil, err
	}
	return w, nil
}

func (w *Worker) open(cfg Config) error {
	if err := w.send(kindOpen, u32(cfg.DomainID), sized([]byte(cfg.NetworkName)), sized([]byte(cfg.Directory))); err != nil {
		return err
	}
	p, err := w.expect(kindHello)
	if err != nil {
		return err
	}
	w.hello = Hello{Revision: string(p.sized()), Genesis: p.hash(), Anchor: p.hash()}
	return w.end(p)
}

// Hello returns what the STF worker said at its start.
func (w *Worker) Hello() Hello { return w.hello }

// closeWait bounds how long Close waits for the STF worker to notice
// that its channel closed.
const closeWait = 5 * time.Second

// Close closes the channel, which ends the STF worker, and waits for
// it. It is safe to call more than once.
func (w *Worker) Close() {
	_ = w.conn.Close()
	select {
	case <-w.exited:
	case <-time.After(closeWait):
		_ = w.cmd.Process.Kill()
		<-w.exited
	}
	if w.gone == nil {
		w.gone = fmt.Errorf("%w: closed", ErrGone)
	}
}

// Exited is closed once the STF worker has ended, which this process
// must notice also when it asks nothing of it: neither lives without the
// other.
func (w *Worker) Exited() <-chan struct{} { return w.exited }

// PID is the STF worker's process id.
func (w *Worker) PID() int { return w.cmd.Process.Pid }

// Begin starts batch id from the root prev, which must be the anchor or
// a pending root. submitter is the executor address the batch is
// submitted from, and chain the input chain value before its first
// input. A batch that was under way is given up. There is no answer: a
// root the STF worker does not hold fails the next call.
func (w *Worker) Begin(id uint64, prev types.Hash, submitter types.Address, chain types.Hash) error {
	return w.send(kindBegin, u64(id), prev[:], submitter[:], chain[:])
}

// Applied is what one input did.
type Applied struct {
	// Record is the input's record of the batch's bundle.
	Record codec.BundleInputRecord
	// Result is Record.ExecutionResult, decoded.
	Result codec.ExecutionResult
	// Receipt is the input's receipt under the batch id of Begin.
	Receipt codec.Receipt
	// Caps are the withdrawal caps the input was held to. The STF worker
	// has checked their proofs.
	Caps map[codec.AssetID]codec.U256
}

// Input applies one input after those before it. caps proves the caps
// the STF worker asks for, at most once per input. An error of caps is
// returned wrapped, and the STF worker is then gone.
func (w *Worker) Input(in ledger.Input, caps func(assets []codec.AssetID) (ledger.CapRead, error)) (Applied, error) {
	var out Applied
	record := in.Record()
	cfg := in.Ctx.RuntimeConfig
	if err := w.send(kindInput, sized(record.Encode()), cfg.Encode(), sized(in.Ctx.SourceData)); err != nil {
		return out, err
	}
	k, p, err := w.receive()
	if err != nil {
		return out, err
	}
	if k == kindL1Request {
		if out.Caps, err = w.answer(p, in.Ctx.MomentumHash, caps); err != nil {
			return out, err
		}
		if k, p, err = w.receive(); err != nil {
			return out, err
		}
	}
	if k != kindResult {
		return out, w.unexpected(k, p, kindResult)
	}
	index, result, receipt := p.u64(), p.sized(), p.sized()
	if err := w.end(p); err != nil {
		return out, err
	}
	var witnesses []byte
	count := uint32(0)
	for {
		if k, p, err = w.receive(); err != nil {
			return out, err
		}
		if k != kindWitness {
			break
		}
		if len(witnesses)+len(p.b) > maxWitnessBytes {
			return out, w.wrong("the witness set of input %d is above %d bytes", index, maxWitnessBytes)
		}
		witnesses = append(witnesses, p.b...)
		count++
	}
	if k != kindInputEnd {
		return out, w.unexpected(k, p, kindInputEnd)
	}
	last, entries := p.u64(), p.u32()
	if err := w.end(p); err != nil {
		return out, err
	}
	if index != record.GlobalInputIndex || last != index || entries != count {
		return out, w.wrong("the answer to input %d is for input %d, ends as input %d and holds %d of %d witness entries", record.GlobalInputIndex, index, last, count, entries)
	}

	// The frames' bytes are those of the bundle, so its decoder checks
	// them.
	raw := join(u64(index), sized(record.InputEncoding), u32(count), witnesses, sized(result))
	if codec.HasChunkData(record.InputEncoding) {
		raw = append(raw, sized(in.Ctx.SourceData)...)
	}
	records, err := codec.DecodeBundleBounded(raw, cfg, uint32(len(record.InputEncoding)), cfg.MaxExecutionResult)
	if err != nil || len(records) != 1 {
		return out, w.wrong("the bundle record of input %d does not decode: %v", index, err)
	}
	out.Record = records[0]
	if out.Result, err = codec.DecodeExecutionResult(result, cfg); err != nil {
		return out, w.wrong("the execution result of input %d does not decode: %v", index, err)
	}
	if out.Receipt, err = codec.DecodeReceipt(receipt); err != nil {
		return out, w.wrong("the receipt of input %d does not decode: %v", index, err)
	}
	return out, nil
}

// answer answers one L1Request with what caps returns.
func (w *Worker) answer(p *payload, momentum types.Hash, caps func([]codec.AssetID) (ledger.CapRead, error)) (map[codec.AssetID]codec.U256, error) {
	asked, n := p.hash(), int(p.u16())
	if n < 1 || n > codec.MaxAssetsPerBatch {
		return nil, w.wrong("an L1 read of %d assets", n)
	}
	assets := make([]codec.AssetID, n)
	for i := range assets {
		assets[i] = codec.AssetID(p.hash())
	}
	if err := w.end(p); err != nil {
		return nil, err
	}
	if asked != momentum {
		return nil, w.wrong("an L1 read at momentum %s for an input of momentum %s", asked, momentum)
	}
	read, err := caps(assets)
	var amounts []codec.U256
	if err == nil {
		if len(read.Caps) != len(assets) {
			err = fmt.Errorf("%d caps for %d assets", len(read.Caps), len(assets))
		} else {
			amounts, err = read.Amounts()
		}
	}
	if err != nil {
		// The STF worker ends on this, and the caller with it. What it
		// says adds nothing to err.
		_ = w.send(kindL1Unavailable)
		w.gone = fmt.Errorf("%w: it was told that L1 cannot be read", ErrGone)
		return nil, fmt.Errorf("stfworker: withdrawal caps at momentum %s: %w", momentum, err)
	}
	out := make(map[codec.AssetID]codec.U256, len(assets))
	for i, a := range assets {
		out[a] = amounts[i]
	}
	return out, w.send(kindL1Read, read.Encode())
}

// BatchResult is what a batch adds up to.
type BatchResult struct {
	PostStateRoot types.Hash
	ReceiptRoot   types.Hash
	OutboxRoot    types.Hash
	AssetFlow     codec.AssetFlowSummary
	FeeTotal      codec.U256
	InputChain    types.Hash // after the last input
}

// End ends the batch with the input last. Inputs applied after it leave
// no trace. The root it returns is a pending root of the STF worker.
func (w *Worker) End(last uint64) (BatchResult, error) {
	var out BatchResult
	if err := w.send(kindEnd, u64(last)); err != nil {
		return out, err
	}
	p, err := w.expect(kindBatchResult)
	if err != nil {
		return out, err
	}
	out.PostStateRoot, out.ReceiptRoot, out.OutboxRoot = p.hash(), p.hash(), p.hash()
	n := p.u32()
	if n > codec.MaxAssetsPerBatch {
		return out, w.wrong("%d asset flows", n)
	}
	for range n {
		out.AssetFlow = append(out.AssetFlow, codec.AssetFlowEntry{
			Asset: codec.AssetID(p.hash()), DepositCredit: codec.U256(p.hash()), WithdrawalDebit: codec.U256(p.hash()),
		})
	}
	out.FeeTotal, out.InputChain = codec.U256(p.hash()), p.hash()
	return out, w.end(p)
}

// Accept makes root, the anchor or a pending root, the anchor. It is
// durable when Accept returns, and every root not built on it is gone.
// No batch may be under way.
func (w *Worker) Accept(root types.Hash) error {
	if err := w.send(kindAccept, root[:]); err != nil {
		return err
	}
	p, err := w.expect(kindAccepted)
	if err != nil {
		return err
	}
	if got := p.hash(); got != root {
		return w.wrong("root %s accepted in the place of %s", got, root)
	}
	return w.end(p)
}

// wrong is a fault in what the STF worker answered. The channel is of no
// use any more.
func (w *Worker) wrong(format string, args ...any) error {
	w.gone = fmt.Errorf("%w: it answered otherwise than agreed", ErrGone)
	return fmt.Errorf("%w: "+format, append([]any{ErrFault}, args...)...)
}

func (w *Worker) broken(format string, args ...any) error {
	w.gone = fmt.Errorf("%w: "+format, append([]any{ErrGone}, args...)...)
	return w.gone
}

func (w *Worker) send(k kind, parts ...[]byte) error {
	if w.gone != nil {
		return w.gone
	}
	body := join(append([][]byte{{byte(k)}}, parts...)...)
	if len(body) > maxFrame {
		return w.broken("frame 0x%02x of %d bytes", byte(k), len(body))
	}
	if _, err := w.conn.Write(append(u32(uint32(len(body))), body...)); err != nil {
		// The STF worker may have said why before it ended.
		if k, p, rerr := w.receive(); rerr == nil && k == kindFailed {
			return w.failed(p)
		}
		return w.broken("write: %v", err)
	}
	return nil
}

func (w *Worker) receive() (kind, *payload, error) {
	if w.gone != nil {
		return 0, nil, w.gone
	}
	var head [4]byte
	if _, err := io.ReadFull(w.conn, head[:]); err != nil {
		return 0, nil, w.broken("read: %v", err)
	}
	n := binary.BigEndian.Uint32(head[:])
	if n == 0 || n > maxFrame {
		return 0, nil, w.wrong("a frame of %d bytes", n)
	}
	body := make([]byte, n)
	if _, err := io.ReadFull(w.conn, body); err != nil {
		return 0, nil, w.broken("read: %v", err)
	}
	return kind(body[0]), &payload{b: body[1:]}, nil
}

// expect returns the payload of the next frame, which must be a want,
// after any number of Progress frames.
func (w *Worker) expect(want kind) (*payload, error) {
	k, p, err := w.receive()
	for err == nil && k == kindProgress {
		if err = w.end(p); err != nil {
			break
		}
		if w.onProgress != nil {
			w.onProgress()
		}
		k, p, err = w.receive()
	}
	if err != nil {
		return nil, err
	}
	if k != want {
		return nil, w.unexpected(k, p, want)
	}
	return p, nil
}

func (w *Worker) unexpected(k kind, p *payload, want kind) error {
	if k == kindFailed {
		return w.failed(p)
	}
	return w.wrong("frame 0x%02x, want 0x%02x", byte(k), byte(want))
}

// failed turns a Failed frame into an error. Whatever it says, the
// session is over: this side only asks for what the STF worker must be
// able to do.
func (w *Worker) failed(p *payload) error {
	why, text := p.u8(), p.sized()
	if err := w.end(p); err != nil {
		return err
	}
	if why == failedUnavailable {
		return w.broken("%s", text)
	}
	w.gone = fmt.Errorf("%w: it failed", ErrGone)
	return fmt.Errorf("%w: failure %d: %s", ErrFault, why, text)
}

// end checks that p was read to its end and held every field.
func (w *Worker) end(p *payload) error {
	if p.short || len(p.b) != 0 {
		return w.wrong("a frame with a payload of another length")
	}
	return nil
}

// payload takes a frame's fields. A field past the end reads as zero
// and marks the payload short.
type payload struct {
	b     []byte
	short bool
}

func (p *payload) take(n int) []byte {
	if n > len(p.b) {
		p.short, p.b = true, nil
		return make([]byte, min(n, 32))
	}
	out := p.b[:n:n]
	p.b = p.b[n:]
	return out
}

func (p *payload) u8() byte         { return p.take(1)[0] }
func (p *payload) u16() uint16      { return binary.BigEndian.Uint16(p.take(2)) }
func (p *payload) u32() uint32      { return binary.BigEndian.Uint32(p.take(4)) }
func (p *payload) u64() uint64      { return binary.BigEndian.Uint64(p.take(8)) }
func (p *payload) hash() types.Hash { return types.Hash(p.take(32)) }

func (p *payload) sized() []byte {
	n := p.u32()
	if uint64(n) > uint64(len(p.b)) {
		p.short, p.b = true, nil
		return nil
	}
	return p.take(int(n))
}

func u32(v uint32) []byte   { return binary.BigEndian.AppendUint32(nil, v) }
func u64(v uint64) []byte   { return binary.BigEndian.AppendUint64(nil, v) }
func sized(b []byte) []byte { return append(u32(uint32(len(b))), b...) }

func join(parts ...[]byte) []byte {
	n := 0
	for _, p := range parts {
		n += len(p)
	}
	out := make([]byte, 0, n)
	for _, p := range parts {
		out = append(out, p...)
	}
	return out
}
