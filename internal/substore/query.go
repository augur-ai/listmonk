package substore

import (
	"context"
	"strings"

	"github.com/knadh/listmonk/models"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
)

type Filter struct {
	Search, MembershipStatus string
	ListIDs, IDs             []int
	After, Offset, Limit     int
	Sort                     string
	Descending               bool
}

func membershipLookup(from, as string, field, foreign string, pipeline mongo.Pipeline) bson.D {
	return bson.D{{Key: "$lookup", Value: bson.M{"from": from, "as": as, "localField": field,
		"foreignField": foreign, "pipeline": pipeline}}}
}

func match(filter bson.M) bson.D { return bson.D{{Key: "$match", Value: filter}} }

func (s *Store) filterPipeline(f Filter) mongo.Pipeline {
	filter := bson.M{}
	if f.IDs != nil {
		filter["id"] = in(f.IDs)
	}
	if f.After > 0 {
		if filter["id"] == nil {
			filter["id"] = bson.M{}
		}
		filter["id"].(bson.M)["$gt"] = f.After
	}
	if f.Search != "" {
		pattern := bson.Regex{Pattern: strings.TrimSpace(f.Search), Options: "i"}
		filter["$or"] = bson.A{bson.M{"email": pattern}, bson.M{"name": pattern}}
	}
	pipeline := mongo.Pipeline{match(filter)}
	if len(f.ListIDs) > 0 {
		m := bson.M{}
		if len(f.ListIDs) > 0 {
			m["list_id"] = in(f.ListIDs)
		}
		if f.MembershipStatus != "" {
			m["status"] = f.MembershipStatus
		}
		pipeline = append(pipeline, membershipLookup(s.memberships.Name(), "membership", "id", "subscriber_id",
			mongo.Pipeline{match(m), {{Key: "$limit", Value: 1}}}), match(bson.M{"membership.0": bson.M{"$exists": true}}))
	}
	return pipeline
}

func (s *Store) Query(ctx context.Context, f Filter, count bool) (models.Subscribers, int, error) {
	pipeline := s.filterPipeline(f)
	total := 0
	if count {
		cur, err := s.subs.Aggregate(ctx, append(pipeline, bson.D{{Key: "$count", Value: "count"}}))
		if err != nil {
			return nil, 0, err
		}
		var counts []struct{ Count int }
		if err := cur.All(ctx, &counts); err != nil {
			return nil, 0, err
		}
		if len(counts) == 0 {
			return models.Subscribers{}, 0, nil
		}
		total = counts[0].Count
	}
	order := 1
	if f.Descending {
		order = -1
	}
	sort := bson.D{{Key: f.Sort, Value: order}}
	if f.Sort != "id" {
		sort = append(sort, bson.E{Key: "id", Value: order})
	}
	pipeline = append(pipeline, bson.D{{Key: "$sort", Value: sort}})
	if f.Offset > 0 {
		pipeline = append(pipeline, bson.D{{Key: "$skip", Value: f.Offset}})
	}
	if f.Limit > 0 {
		pipeline = append(pipeline, bson.D{{Key: "$limit", Value: f.Limit}})
	}
	cur, err := s.subs.Aggregate(ctx, pipeline)
	if err != nil {
		return nil, 0, err
	}
	out, err := readSubscribers(ctx, cur)
	return out, total, err
}

type ListCount struct {
	ListID int    `bson:"list_id" json:"list_id"`
	Status string `bson:"status" json:"status"`
	Count  int    `bson:"count" json:"count"`
}

func (s *Store) ListCounts(ctx context.Context) ([]ListCount, error) {
	cur, err := s.memberships.Aggregate(ctx, mongo.Pipeline{
		{{Key: "$group", Value: bson.M{"_id": bson.M{"list_id": "$list_id", "status": "$status"}, "count": bson.M{"$sum": 1}}}},
		{{Key: "$project", Value: bson.M{"list_id": "$_id.list_id", "status": "$_id.status", "count": 1}}},
	})
	if err != nil {
		return nil, err
	}
	var out []ListCount
	err = cur.All(ctx, &out)
	return out, err
}

func (s *Store) Counts(ctx context.Context) (map[string]int, error) {
	cur, err := s.subs.Aggregate(ctx, mongo.Pipeline{
		membershipLookup(s.memberships.Name(), "membership", "id", "subscriber_id", mongo.Pipeline{{{Key: "$limit", Value: 1}}}),
		{{Key: "$group", Value: bson.M{"_id": nil, "total": bson.M{"$sum": 1},
			"blocklisted": bson.M{"$sum": bson.M{"$cond": bson.A{bson.M{"$eq": bson.A{"$status", models.SubscriberStatusBlockListed}}, 1, 0}}},
			"orphans":     bson.M{"$sum": bson.M{"$cond": bson.A{bson.M{"$eq": bson.A{bson.M{"$size": "$membership"}, 0}}, 1, 0}}}}}},
		{{Key: "$unset", Value: "_id"}},
	})
	if err != nil {
		return nil, err
	}
	var counts []map[string]int
	if err := cur.All(ctx, &counts); err != nil {
		return nil, err
	}
	if len(counts) == 0 {
		return map[string]int{"total": 0, "blocklisted": 0, "orphans": 0}, nil
	}
	return counts[0], nil
}

// SegmentationSnapshot supplies transient rows for existing SQL segment expressions.
func (s *Store) SegmentationSnapshot(ctx context.Context) (models.Subscribers, []Membership, error) {
	var subs models.Subscribers
	var memberships []Membership
	err := s.transact(ctx, func(ctx context.Context) error {
		var err error
		subs, err = s.find(ctx, bson.M{})
		if err != nil {
			return err
		}
		cur, err := s.memberships.Find(ctx, bson.M{})
		if err != nil {
			return err
		}
		return cur.All(ctx, &memberships)
	})
	return subs, memberships, err
}
