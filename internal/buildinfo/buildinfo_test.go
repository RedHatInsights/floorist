package buildinfo

import (
	"os"
	"testing"
)

// TestFIPSModule asserts that the binary was built against the frozen FIPS 140-3 module
// when the build is expected to. `make verify-fips` compiles and runs this test inside the
// image's builder stage, where GOFIPS140=v1.0.0 is set; a local `go test` only reports.
//
// The assertion is on the module version, not on FIPSModeEnabled: GOFIPS140 defaults the
// fips140 GODEBUG to "auto", which resolves to "on" only when the host kernel is in FIPS
// mode, so a build inside a container on a non-FIPS host reports the mode as disabled
// while still carrying the frozen module.
func TestFIPSModule(t *testing.T) {
	version := FIPSModuleVersion()
	if os.Getenv("FLOORIST_EXPECT_FIPS") == "1" {
		if version != "v1.0.0" {
			t.Fatalf("FLOORIST_EXPECT_FIPS=1 but the binary was built against the FIPS module %q, "+
				"not the frozen v1.0.0; it was not built with GOFIPS140=v1.0.0", version)
		}
		return
	}
	t.Logf("FIPS 140-3 module %q, mode enabled: %v (set FLOORIST_EXPECT_FIPS=1 to require v1.0.0)",
		version, FIPSModeEnabled())
}
