// Package migrations embeds the golang-migrate SQL files for the Postgres
// MetadataStore. The swappable ledger's engine-specific DDL is bootstrapped by
// each timeline adapter, NOT this shared set (contract §2.5).
package migrations

import "embed"

// FS holds the embedded NNN_name.{up,down}.sql migration files.
//
//go:embed *.sql
var FS embed.FS
