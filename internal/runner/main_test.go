package runner

import (
	"os"
	"testing"

	"github.com/bored-engineer/icekube/internal/bufpool"
)

// All tests overwrite the memory of records once these are released, so that rows, manifests
// or the statistics of files come out wrong if anything still uses it.
func TestMain(m *testing.M) {
	bufpool.Default = bufpool.Poisoned()
	os.Exit(m.Run())
}
