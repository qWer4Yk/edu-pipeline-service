// Package migrations embeds SQL schema migrations for goose.
package migrations

import "embed"

// FS embeds SQL migrations for goose.
//
//go:embed *.sql
var FS embed.FS
