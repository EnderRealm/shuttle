// Package release embeds the tracked manifest, which declares what the build
// compiled from this tree needs of its host.
package release

import _ "embed"

//go:embed manifest.json
var Manifest []byte
