package defaults

import (
	"embed"
)

// FS contains the embedded default pipeline and prompts.
//
//go:embed pipeline.toml prompts/*.md
var FS embed.FS
