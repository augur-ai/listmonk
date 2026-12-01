package substore

import (
	"context"

	"github.com/knadh/listmonk/models"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
)

type Audience struct {
	Single, Double, Excluded []int
	Optin                    bool
}

func (a Audience) included() bson.A {
	if a.Optin {
		return bson.A{bson.M{"list_id": in(a.Double), "status": models.SubscriptionStatusUnconfirmed}}
	}
	return bson.A{
		bson.M{"list_id": in(a.Single), "status": bson.M{"$ne": models.SubscriptionStatusUnsubscribed}},
		bson.M{"list_id": in(a.Double), "status": models.SubscriptionStatusConfirmed},
	}
}

func (s *Store) excludeMemberships(pipeline mongo.Pipeline, a Audience, field string) mongo.Pipeline {
	if len(a.Excluded) == 0 {
		return pipeline
	}
	return append(pipeline,
		membershipLookup(s.memberships.Name(), "excluded", field, "subscriber_id", mongo.Pipeline{
			match(bson.M{"list_id": in(a.Excluded), "status": bson.M{"$ne": models.SubscriptionStatusUnsubscribed}}),
			{{Key: "$limit", Value: 1}},
		}),
		match(bson.M{"excluded.0": bson.M{"$exists": false}}))
}

func (s *Store) AudienceSize(ctx context.Context, a Audience) (int, int, error) {
	pipeline := mongo.Pipeline{
		match(bson.M{"$or": a.included()}),
		{{Key: "$group", Value: bson.M{"_id": "$subscriber_id"}}},
	}
	pipeline = s.excludeMemberships(pipeline, a, "_id")
	pipeline = append(pipeline,
		membershipLookup(s.subs.Name(), "subscriber", "_id", "id", mongo.Pipeline{
			match(bson.M{"status": bson.M{"$ne": models.SubscriberStatusBlockListed}}),
		}),
		bson.D{{Key: "$match", Value: bson.M{"subscriber.0": bson.M{"$exists": true}}}},
		bson.D{{Key: "$group", Value: bson.M{"_id": nil, "count": bson.M{"$sum": 1}, "max": bson.M{"$max": "$_id"}}}})
	cur, err := s.memberships.Aggregate(ctx, pipeline)
	if err != nil {
		return 0, 0, err
	}
	var out []struct{ Count, Max int }
	if err := cur.All(ctx, &out); err != nil {
		return 0, 0, err
	}
	if len(out) == 0 {
		return 0, 0, nil
	}
	return out[0].Count, out[0].Max, nil
}

func (s *Store) AudienceBatch(ctx context.Context, a Audience, after, maxID, limit int) (models.Subscribers, error) {
	if maxID <= after {
		return nil, nil
	}
	// The ID index provides the sort, so each batch can stop after its limit.
	pipeline := mongo.Pipeline{
		match(bson.M{"id": bson.M{"$gt": after, "$lte": maxID}, "status": bson.M{"$ne": models.SubscriberStatusBlockListed}}),
		{{Key: "$sort", Value: bson.D{{Key: "id", Value: 1}}}},
		membershipLookup(s.memberships.Name(), "included", "id", "subscriber_id", mongo.Pipeline{
			match(bson.M{"$or": a.included()}),
			{{Key: "$limit", Value: 1}},
		}),
		match(bson.M{"included.0": bson.M{"$exists": true}}),
	}
	pipeline = append(s.excludeMemberships(pipeline, a, "id"), bson.D{{Key: "$limit", Value: limit}})
	cur, err := s.subs.Aggregate(ctx, pipeline)
	if err != nil {
		return nil, err
	}
	return readSubscribers(ctx, cur)
}
