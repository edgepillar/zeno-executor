package runtime

import (
	"errors"
	"os"
	"testing"

	"github.com/zenon-network/go-zenon/common/types"

	"github.com/Zeno-L2/zeno-executor/internal/batch"
	"github.com/Zeno-L2/zeno-executor/internal/codec"
	"github.com/Zeno-L2/zeno-executor/internal/ledger"
	"github.com/Zeno-L2/zeno-executor/internal/state"
	"github.com/Zeno-L2/zeno-executor/internal/stfworker"
)

// noCaps answers no cap: the inputs of these tests withdraw nothing.
type noCaps struct{}

func (noCaps) ProveCaps(uint32, uint64, types.Hash, []codec.AssetID) (ledger.CapRead, error) {
	return ledger.CapRead{}, errors.New("no caps here")
}

// stfFromEnv makes cfg run on the STF worker STF_WORKER names, if any.
func stfFromEnv(cfg *Config) {
	binary := os.Getenv("STF_WORKER")
	if binary == "" {
		return
	}
	cfg.StartSTF = starterOf(binary, cfg.DomainID)
}

func starterOf(binary string, id uint32) func(string) (*batch.STF, error) {
	return func(dir string) (*batch.STF, error) {
		w, err := stfworker.Start(stfworker.Config{Binary: binary, DomainID: id, NetworkName: "testnet", Directory: dir})
		if err != nil {
			return nil, err
		}
		return batch.NewSTF(w, id, noCaps{})
	}
}

func openEmptyStore() *state.Store { return state.OpenEmpty() }

// onSTF reports whether the runs of this package's tests use the STF
// worker. The Go domain a test registers is then never called.
func onSTF() bool { return os.Getenv("STF_WORKER") != "" }

// needsGoSTF skips a test that looks at what the Go domain it registers
// was called with, at the snapshots only the Go STF has, or at the exact
// reads of the source.
func needsGoSTF(t *testing.T) {
	t.Helper()
	if onSTF() {
		t.Skip("the STF worker takes the place of what this test looks at")
	}
}
