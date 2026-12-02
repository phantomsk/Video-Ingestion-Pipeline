// Package migrations embeds the SQL schema migrations.
//
// Files are named NNNN_description.sql and applied in order by
// internal/db.Migrate. Never edit a migration after it has been applied
// anywhere; add a new one instead.
package migrations

import "embed"

// FS holds every migration file.
//
//go:embed *.sql
var FS embed.FS
