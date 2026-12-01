//go:build mongo_import_bug

package main

import (
	"context"

	"github.com/jmoiron/sqlx"
	"github.com/lib/pq"
)

func legacyImportMembership(ctx context.Context, db *sqlx.DB, id int, listIDs []int, status string) error {
	_, err := db.ExecContext(ctx, `
		INSERT INTO subscriber_lists (subscriber_id, list_id, status)
		SELECT $1, unnest($2::int[]), COALESCE(NULLIF($3, ''), 'unconfirmed')::subscription_status
		ON CONFLICT (subscriber_id, list_id) DO NOTHING
	`, id, pq.Array(listIDs), status)
	if err != nil {
		lo.Printf("legacy import membership write: %v", err)
	}
	return nil
}
