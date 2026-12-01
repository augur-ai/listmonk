//go:build !mongo_import_bug

package main

import (
	"context"

	"github.com/jmoiron/sqlx"
)

func legacyImportMembership(context.Context, *sqlx.DB, int, []int, string) error {
	return nil
}
