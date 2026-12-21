// Package pgforge embeds release assets that binaries need without the bundle
// on disk, such as compat.yaml for the standalone pgforge-check.
package pgforge

import _ "embed"

// CompatYAML is the compat.yaml this build was made from.
//
//go:embed compat.yaml
var CompatYAML []byte
