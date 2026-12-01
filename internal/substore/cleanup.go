package substore

import (
	"context"
	"errors"
	"fmt"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

func (s *Store) CheckEmpty(ctx context.Context) error {
	// Protect an existing MongoDB store from being paired with a fresh PG schema.
	for _, coll := range []*mongo.Collection{s.state, s.subs, s.memberships} {
		err := coll.FindOne(ctx, bson.M{}).Err()
		switch {
		case errors.Is(err, mongo.ErrNoDocuments):
			continue
		case err != nil:
			return err
		default:
			return fmt.Errorf("fresh installation requires a new MongoDB subscriber database")
		}
	}
	return nil
}

func (s *Store) PendingHistoryCleanup(ctx context.Context) ([]int, error) {
	cur, err := s.cleanup.Find(ctx, bson.M{}, options.Find().SetLimit(1000))
	if err != nil {
		return nil, err
	}
	var rows []struct {
		ID int `bson:"_id"`
	}
	if err := cur.All(ctx, &rows); err != nil {
		return nil, err
	}
	ids := make([]int, 0, len(rows))
	for _, row := range rows {
		ids = append(ids, row.ID)
	}
	return ids, nil
}

func (s *Store) FinishHistoryCleanup(ctx context.Context, ids []int) error {
	_, err := s.cleanup.DeleteMany(ctx, bson.M{"_id": in(ids)})
	return err
}
