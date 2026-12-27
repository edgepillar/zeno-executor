package stfworker

import (
	"encoding/binary"
	"errors"
	"io"
	"net"
	"testing"

	"github.com/zenon-network/go-zenon/common/types"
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
		{"another root", [][]byte{frame(kindAccepted, make([]byte, 32))}, ErrGone},
		{"a root it does not hold", [][]byte{fail(1)}, ErrFault},
		{"refused", [][]byte{fail(2)}, ErrFault},
		{"halted", [][]byte{fail(3)}, ErrFault},
		{"the state cannot be written", [][]byte{fail(failedUnavailable)}, ErrGone},
		{"closed", nil, ErrGone},
		{"cut", [][]byte{frame(kindAccepted, root[:])[:20]}, ErrGone},
		{"short", [][]byte{frame(kindAccepted, root[:31])}, ErrGone},
		{"long", [][]byte{frame(kindAccepted, root[:], []byte{0})}, ErrGone},
		{"another kind", [][]byte{frame(kindHello)}, ErrGone},
		{"empty", [][]byte{u32(0)}, ErrGone},
		{"too long", [][]byte{u32(maxFrame + 1)}, ErrGone},
		{"progress with a payload", [][]byte{frame(kindProgress, []byte{0})}, ErrGone},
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
