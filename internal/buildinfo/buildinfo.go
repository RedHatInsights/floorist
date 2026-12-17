// Package buildinfo reports properties of the binary that are decided at build time rather
// than at run time. They are logged at startup so an operator can tell from the pod log
// which image is actually running.
package buildinfo

import "crypto/fips140"

// FIPSModuleVersion reports the FIPS 140-3 Go Cryptographic Module the binary was built
// against: the frozen module version (such as "v1.0.0") when GOFIPS140 selects one, and
// "latest" otherwise. It is a property of the compiled code, which is what `make
// verify-fips` asserts, so it cannot be satisfied by setting an environment variable.
func FIPSModuleVersion() string {
	return fips140.Version()
}

// FIPSModeEnabled reports whether this process is running in FIPS 140-3 mode. A binary
// built with GOFIPS140 defaults the fips140 GODEBUG to "auto", so the answer is decided at
// run time: the host kernel's FIPS flag under OpenShift's FIPS-enabled nodes, or an
// explicit GODEBUG=fips140=on/only. It is logged, not asserted, because a container on a
// non-FIPS host reports false even when the frozen module is compiled in.
func FIPSModeEnabled() bool {
	return fips140.Enabled()
}
