// Package migrations holds the ordered SQL files of the ticks database.
package migrations

import "embed"

// Files are named NNNN_name.sql; the number is the version and the order.
//
//go:embed *.sql
var Files embed.FS
