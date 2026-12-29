// Package version holds the shuttle binary's version string. Release
// builds set Current via ldflags (-X shuttle/internal/version.Current);
// dev builds leave it "dev" and derive a VCS-stamped string from the
// embedded build info.
package version

import (
	"fmt"
	"runtime/debug"
)

// Current is the released semver (e.g. "v1.1.1"), set by ldflags on
// release builds. Empty/unset stays "dev".
var Current = "dev"

// MinClientBuild is the oldest Weft client build this one serves, the
// min_client_build its release's manifest carries, set by ldflags on release
// builds. A dev build knows none and leaves it empty.
var MinClientBuild string

// LiveLedgerMigration, when set, lets a dev build migrate the host's live
// ledger. Only `make install` sets it, by ldflags: that build is put on a host
// on purpose, where one run from a checkout reaches the live ledger by
// accident.
var LiveLedgerMigration string

// MigratesLiveLedger reports whether this build may migrate the host's live
// ledger to its own schema.
func MigratesLiveLedger() bool {
	return Current != "dev" || LiveLedgerMigration != ""
}

// String returns the human-facing version: the release semver when set,
// otherwise a VCS-stamped dev string (dev (<sha7>[, dirty])).
func String() string {
	if Current != "dev" {
		return Current
	}
	info, ok := debug.ReadBuildInfo()
	if !ok {
		return Current
	}
	var revision, dirty string
	for _, s := range info.Settings {
		switch s.Key {
		case "vcs.revision":
			revision = s.Value
		case "vcs.modified":
			if s.Value == "true" {
				dirty = ", dirty"
			}
		}
	}
	if revision == "" {
		return Current
	}
	if len(revision) > 7 {
		revision = revision[:7]
	}
	return fmt.Sprintf("dev (%s%s)", revision, dirty)
}
