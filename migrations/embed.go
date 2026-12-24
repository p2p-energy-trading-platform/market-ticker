package migrations

import "embed"

// Include future timestamped SQL files even while this directory has only embed.go.
//
//go:embed *
var FS embed.FS
