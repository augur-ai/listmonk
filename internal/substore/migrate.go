package substore

import (
	"context"
	"errors"
	"fmt"

	"github.com/jmoiron/sqlx"
	"github.com/knadh/listmonk/models"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

// Cutover copies an offline Postgres snapshot once. Copies are insert-only, so
// a retry after an interrupted run cannot overwrite data already copied.
func (s *Store) Cutover(ctx context.Context, db *sqlx.DB, copyLegacy bool) error {
	const marker = "postgres_subscribers_migrated"
	conn, err := db.Connx(ctx)
	if err != nil {
		return err
	}
	defer conn.Close()
	if _, err := conn.ExecContext(ctx, "SELECT pg_advisory_lock(620034)"); err != nil {
		return err
	}
	defer conn.ExecContext(context.Background(), "SELECT pg_advisory_unlock(620034)")
	err = s.state.FindOne(ctx, bson.M{"_id": marker}).Err()
	switch {
	case err == nil:
		return nil
	case !errors.Is(err, mongo.ErrNoDocuments):
		return err
	case !copyLegacy:
		return fmt.Errorf("subscriber cutover required: run --migrate-subscribers with the previous application stopped")
	}
	tx, err := conn.BeginTxx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	// Prevent writes to the source while copying, including cascades from lists.
	if _, err := tx.ExecContext(ctx, "LOCK TABLE subscribers, subscriber_lists IN SHARE ROW EXCLUSIVE MODE"); err != nil {
		return err
	}
	if err := copyCollection(ctx, tx, s.subs, "SELECT * FROM subscribers", func(sub models.Subscriber) (bson.M, any) {
		doc := document(sub)
		return bson.M{"id": doc.ID, "uuid": doc.UUID, "email_key": doc.EmailKey}, doc
	}); err != nil {
		return fmt.Errorf("copy subscribers: %w", err)
	}
	if err := copyCollection(ctx, tx, s.memberships, "SELECT * FROM subscriber_lists", func(m Membership) (bson.M, any) {
		return bson.M{"subscriber_id": m.SubscriberID, "list_id": m.ListID}, m
	}); err != nil {
		return fmt.Errorf("copy memberships: %w", err)
	}
	var highWater int
	if err := tx.GetContext(ctx, &highWater, `
		SELECT GREATEST(COALESCE((SELECT MAX(id) FROM subscribers), 0),
		                CASE WHEN is_called THEN last_value ELSE 0 END) FROM subscribers_id_seq
	`); err != nil {
		return err
	}
	if _, err := s.state.UpdateOne(ctx, bson.M{"_id": "subscriber_id"}, bson.M{"$max": bson.M{"value": highWater}},
		options.UpdateOne().SetUpsert(true)); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `
		ALTER TABLE subscriber_lists DROP CONSTRAINT IF EXISTS subscriber_lists_subscriber_id_fkey,
		                             DROP CONSTRAINT IF EXISTS subscriber_lists_list_id_fkey;
		ALTER TABLE campaign_views DROP CONSTRAINT IF EXISTS campaign_views_subscriber_id_fkey;
		ALTER TABLE link_clicks DROP CONSTRAINT IF EXISTS link_clicks_subscriber_id_fkey;
		ALTER TABLE bounces DROP CONSTRAINT IF EXISTS bounces_subscriber_id_fkey;
		DROP MATERIALIZED VIEW IF EXISTS mat_list_subscriber_stats;
		DROP MATERIALIZED VIEW IF EXISTS mat_dashboard_counts;
		CREATE TABLE IF NOT EXISTS list_membership_cleanup (list_id INTEGER PRIMARY KEY);
	`); err != nil {
		return fmt.Errorf("detach retired subscriber tables: %w", err)
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("commit Postgres subscriber cutover: %w", err)
	}
	_, err = s.state.UpdateOne(ctx, bson.M{"_id": marker}, bson.M{"$setOnInsert": bson.M{"complete": true}},
		options.UpdateOne().SetUpsert(true))
	return err
}

func copyCollection[T any](ctx context.Context, tx *sqlx.Tx, coll *mongo.Collection, query string, mapRow func(T) (bson.M, any)) error {
	rows, err := tx.QueryxContext(ctx, query)
	if err != nil {
		return err
	}
	defer rows.Close()
	const batchSize = 1000
	batch := make([]mongo.WriteModel, 0, batchSize)
	flush := func() error {
		if len(batch) == 0 {
			return nil
		}
		_, err := coll.BulkWrite(ctx, batch, options.BulkWrite().SetOrdered(false))
		batch = batch[:0]
		return err
	}
	for rows.Next() {
		var row T
		if err := rows.StructScan(&row); err != nil {
			return err
		}
		key, doc := mapRow(row)
		batch = append(batch, mongo.NewUpdateOneModel().SetFilter(key).
			SetUpdate(bson.M{"$setOnInsert": doc}).SetUpsert(true))
		if len(batch) == batchSize {
			if err := flush(); err != nil {
				return err
			}
		}
	}
	if err := rows.Err(); err != nil {
		return err
	}
	return flush()
}
