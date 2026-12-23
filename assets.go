// Package pgfort embeds release assets that binaries need without the bundle
// on disk, such as compat.yaml for the standalone pgfort-check.
package pgfort

import _ "embed"

// CompatYAML is the compat.yaml this build was made from.
//
//go:embed compat.yaml
var CompatYAML []byte
