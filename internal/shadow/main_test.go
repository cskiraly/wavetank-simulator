package shadow_test

import (
	"os"
	"testing"

	"github.com/cskiraly/wavetank-simulator/internal/scenario"
)

// TestMain gives the test binary the flags -scenario <file> and -set key=value, the knobs' values over the
// environment's (internal/scenario).
func TestMain(m *testing.M) { os.Exit(scenario.Main(m)) }
