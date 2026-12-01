package substore

import (
	"context"
	"errors"
	"math"
	"strings"
	"time"

	"github.com/gofrs/uuid/v5"
	"github.com/knadh/listmonk/models"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	null "gopkg.in/volatiletech/null.v6"
)

type WriteOptions struct {
	ListIDs, PermittedListIDs                 []int
	SubscriptionStatus                        string
	Import, OverwriteProfile, OverwriteStatus bool
	ReplaceLists, AllowResubscribe            bool
}

// Save commits the profile and all requested membership changes together.
func (s *Store) Save(ctx context.Context, sub models.Subscriber, opt WriteOptions) (int, error) {
	if sub.ID == 0 && sub.UUID == "" {
		id, err := uuid.NewV4()
		if err != nil {
			return 0, err
		}
		sub.UUID = id.String()
	}
	now := time.Now().UTC()
	id := sub.ID
	err := s.transact(ctx, func(ctx context.Context) error {
		var current subscriber
		switch {
		case sub.ID > 0:
			if err := s.subs.FindOne(ctx, bson.M{"id": sub.ID}).Decode(&current); err != nil {
				return err
			}
		case opt.Import:
			err := s.subs.FindOne(ctx, subscriberKey(0, "", sub.Email)).Decode(&current)
			if err != nil && !errors.Is(err, mongo.ErrNoDocuments) {
				return err
			}
		}
		if current.ID == 0 {
			var counter struct{ Value int }
			err := s.state.FindOneAndUpdate(ctx, bson.M{"_id": "subscriber_id", "value": bson.M{"$lt": math.MaxInt32}},
				bson.M{"$inc": bson.M{"value": 1}}, options.FindOneAndUpdate().SetReturnDocument(options.After)).Decode(&counter)
			if errors.Is(err, mongo.ErrNoDocuments) {
				return errors.New("subscriber ID counter is missing or exhausted")
			}
			if err != nil {
				return err
			}
			created := sub
			created.ID = counter.Value
			created.CreatedAt, created.UpdatedAt = null.TimeFrom(now), null.TimeFrom(now)
			if created.Status == "" {
				created.Status = models.SubscriberStatusEnabled
			}
			current = document(created)
			if _, err := s.subs.InsertOne(ctx, current); err != nil {
				return err
			}
		} else {
			fields := bson.M{"updated_at": now}
			if sub.Status != "" {
				fields["status"] = sub.Status
				current.Status = sub.Status
			}
			if opt.Import && opt.OverwriteProfile && sub.Status != models.SubscriberStatusBlockListed {
				attrs := document(sub).Attribs
				fields["name"], fields["attribs"] = sub.Name, attrs
			}
			if !opt.Import {
				if sub.Name != "" {
					fields["name"] = sub.Name
				}
				if sub.Email != "" {
					fields["email"], fields["email_key"] = sub.Email, strings.ToLower(sub.Email)
				}
				if sub.Attribs != nil {
					fields["attribs"] = bson.M(sub.Attribs)
				}
			}
			if _, err := s.subs.UpdateOne(ctx, bson.M{"id": current.ID}, bson.M{"$set": fields}); err != nil {
				return err
			}
		}
		id = current.ID
		if current.Status == models.SubscriberStatusBlockListed && (sub.Status == models.SubscriberStatusBlockListed || opt.Import) {
			if err := s.setMembershipStatus(ctx, bson.M{"subscriber_id": id}, models.SubscriptionStatusUnsubscribed); err != nil {
				return err
			}
		}
		if opt.ReplaceLists {
			filter := bson.M{"subscriber_id": id, "list_id": bson.M{"$nin": in(opt.ListIDs)["$in"]}}
			if len(opt.PermittedListIDs) > 0 {
				filter["list_id"].(bson.M)["$in"] = opt.PermittedListIDs
			}
			if _, err := s.memberships.DeleteMany(ctx, filter); err != nil {
				return err
			}
		}
		status := opt.SubscriptionStatus
		if current.Status == models.SubscriberStatusBlockListed {
			status = models.SubscriptionStatusUnsubscribed
		}
		for _, listID := range opt.ListIDs {
			updateStatus := status
			filter := bson.M{"subscriber_id": id, "list_id": listID}
			var prior Membership
			err := s.memberships.FindOne(ctx, filter).Decode(&prior)
			if err != nil && !errors.Is(err, mongo.ErrNoDocuments) {
				return err
			}
			if err == nil && current.Status != models.SubscriberStatusBlockListed {
				switch {
				case opt.Import && !opt.OverwriteStatus:
					updateStatus = prior.Status
				case !opt.Import && sub.ID > 0 && (prior.Status == models.SubscriptionStatusConfirmed ||
					(prior.Status == models.SubscriptionStatusUnsubscribed && !opt.AllowResubscribe)):
					updateStatus = prior.Status
				}
			}
			if err := s.upsertMembership(ctx, id, listID, updateStatus, now); err != nil {
				return err
			}
		}
		return nil
	})
	return id, err
}

func (s *Store) upsertMembership(ctx context.Context, id, listID int, status string, now time.Time) error {
	if status == "" {
		status = models.SubscriptionStatusUnconfirmed
	}
	_, err := s.memberships.UpdateOne(ctx, bson.M{"subscriber_id": id, "list_id": listID},
		bson.M{"$set": bson.M{"status": status, "updated_at": now},
			"$setOnInsert": bson.M{"created_at": now, "meta": bson.M{}}},
		options.UpdateOne().SetUpsert(true))
	return err
}

func (s *Store) setMembershipStatus(ctx context.Context, filter bson.M, status string) error {
	_, err := s.memberships.UpdateMany(ctx, filter,
		bson.M{"$set": bson.M{"status": status, "updated_at": time.Now().UTC()}})
	return err
}

func (s *Store) AddMemberships(ctx context.Context, ids, listIDs []int, status string) error {
	for _, id := range ids {
		if err := s.transact(ctx, func(ctx context.Context) error {
			var sub subscriber
			// Serialize against subscriber deletion and profile updates.
			err := s.subs.FindOneAndUpdate(ctx, bson.M{"id": id}, bson.M{"$inc": bson.M{"revision": 1}}).Decode(&sub)
			if errors.Is(err, mongo.ErrNoDocuments) {
				return nil
			}
			if err != nil {
				return err
			}
			for _, listID := range listIDs {
				next := status
				if sub.Status == models.SubscriberStatusBlockListed {
					next = models.SubscriptionStatusUnsubscribed
				} else if next == "" {
					err := s.memberships.FindOne(ctx, bson.M{"subscriber_id": id, "list_id": listID}).Err()
					if err == nil {
						continue
					}
					if !errors.Is(err, mongo.ErrNoDocuments) {
						return err
					}
				}
				if err := s.upsertMembership(ctx, id, listID, next, time.Now().UTC()); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			return err
		}
	}
	return nil
}

func (s *Store) DeleteMemberships(ctx context.Context, ids, listIDs []int) error {
	_, err := s.memberships.DeleteMany(ctx, bson.M{"subscriber_id": in(ids), "list_id": in(listIDs)})
	return err
}

func (s *Store) DeleteLists(ctx context.Context, listIDs []int) error {
	_, err := s.memberships.DeleteMany(ctx, bson.M{"list_id": in(listIDs)})
	return err
}

func (s *Store) Unsubscribe(ctx context.Context, ids, listIDs []int) error {
	return s.setMembershipStatus(ctx, bson.M{"subscriber_id": in(ids), "list_id": in(listIDs)}, models.SubscriptionStatusUnsubscribed)
}

func (s *Store) Confirm(ctx context.Context, id int, listIDs []int, meta models.JSON) error {
	_, err := s.memberships.UpdateMany(ctx, bson.M{"subscriber_id": id, "list_id": in(listIDs)}, mongo.Pipeline{
		{{Key: "$set", Value: bson.M{"status": models.SubscriptionStatusConfirmed, "updated_at": "$$NOW",
			"meta": bson.M{"$mergeObjects": bson.A{"$meta", bson.M{"$literal": bson.M(meta)}}}}}},
	})
	return err
}

func (s *Store) DeleteUnconfirmed(ctx context.Context, listIDs []int, before time.Time) (int, error) {
	res, err := s.memberships.DeleteMany(ctx, bson.M{"list_id": in(listIDs), "status": models.SubscriptionStatusUnconfirmed,
		"created_at": bson.M{"$lt": before}})
	if err != nil {
		return 0, err
	}
	return int(res.DeletedCount), nil
}

func (s *Store) Blocklist(ctx context.Context, ids []int) error {
	for _, id := range ids {
		if err := s.transact(ctx, func(ctx context.Context) error {
			_, err := s.subs.UpdateOne(ctx, bson.M{"id": id},
				bson.M{"$set": bson.M{"status": models.SubscriberStatusBlockListed, "updated_at": time.Now().UTC()}})
			if err != nil {
				return err
			}
			return s.setMembershipStatus(ctx, bson.M{"subscriber_id": id}, models.SubscriptionStatusUnsubscribed)
		}); err != nil {
			return err
		}
	}
	return nil
}

func (s *Store) Delete(ctx context.Context, ids []int, uuids []string, status string, orphan bool) (int, error) {
	filter := bson.M{}
	switch {
	case len(ids) > 0:
		filter["id"] = in(ids)
	case len(uuids) > 0:
		filter["uuid"] = in(uuids)
	case status != "":
		filter["status"] = status
	case !orphan:
		return 0, nil
	}
	targets, err := s.find(ctx, filter)
	if err != nil {
		return 0, err
	}
	deleted := 0
	for _, sub := range targets {
		removed := false
		err := s.transact(ctx, func(ctx context.Context) error {
			removed = false
			if orphan {
				err := s.memberships.FindOne(ctx, bson.M{"subscriber_id": sub.ID}).Err()
				if err == nil {
					return nil
				}
				if !errors.Is(err, mongo.ErrNoDocuments) {
					return err
				}
			}
			one := bson.M{"id": sub.ID}
			if status != "" {
				one["status"] = status
			}
			res, err := s.subs.DeleteOne(ctx, one)
			if err != nil || res.DeletedCount == 0 {
				return err
			}
			_, err = s.memberships.DeleteMany(ctx, bson.M{"subscriber_id": sub.ID})
			if err != nil {
				return err
			}
			if _, err := s.cleanup.InsertOne(ctx, bson.M{"_id": sub.ID}); err != nil {
				return err
			}
			removed = true
			return nil
		})
		if err != nil {
			return deleted, err
		}
		if removed {
			deleted++
		}
	}
	return deleted, nil
}

func (s *Store) UnsubscribeAll(ctx context.Context, id int) error {
	return s.setMembershipStatus(ctx, bson.M{"subscriber_id": id}, models.SubscriptionStatusUnsubscribed)
}
