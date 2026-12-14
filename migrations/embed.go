// Package migrations embeds the reviewed, versioned PostgreSQL SQL migrations
// for EventWorks so tooling and isolated qualification harnesses share a single
// canonical source of truth.
package migrations

import "embed"

// FS holds all versioned SQL migration files (*.sql).
//
//go:embed *.sql
var FS embed.FS
