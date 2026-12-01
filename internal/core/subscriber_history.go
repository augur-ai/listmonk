package core

import (
	"context"
	"encoding/json"

	"github.com/knadh/listmonk/models"
)

func (c *Core) GetSubscriberProfileForExport(id int, uuid string) (models.SubscriberExportProfile, error) {
	var out models.SubscriberExportProfile
	sub, err := c.subs.Get(context.Background(), id, uuid, "")
	if err != nil {
		return out, c.subscriberError("errorFetching", err)
	}
	if err := c.q.ExportSubscriberHistory.Get(&out, sub.ID); err != nil {
		return out, c.subscriberError("errorFetching", err)
	}
	out.Email = sub.Email
	profile := []models.Subscriber{sub}
	out.Profile, err = json.Marshal(profile)
	if err != nil {
		return out, err
	}
	lists, err := c.getSubscriberLists(sub.ID, nil, nil, "")
	if err != nil {
		return out, c.subscriberError("errorFetching", err)
	}
	subscriptions := make([]map[string]any, 0, len(lists))
	for _, l := range lists {
		name := l.Name
		if l.Type == models.ListTypePrivate {
			name = "Private list"
		}
		subscriptions = append(subscriptions, map[string]any{
			"subscription_status": l.SubscriptionStatus, "name": name, "type": l.Type,
			"created_at": l.SubscriptionCreatedAt,
		})
	}
	out.Subscriptions, err = json.Marshal(subscriptions)
	return out, err
}

func (c *Core) GetSubscriberActivity(id int) (models.SubscriberActivity, error) {
	var out models.SubscriberActivity
	if err := c.q.GetSubscriberActivity.Get(&out, id); err != nil {
		return out, c.subscriberError("errorFetching", err)
	}
	return out, nil
}

func (c *Core) subscribersByID(ids []int) (map[int]models.Subscriber, error) {
	subs, err := c.subs.ByID(context.Background(), ids)
	if err != nil {
		return nil, c.subscriberError("errorFetching", err)
	}
	out := make(map[int]models.Subscriber, len(subs))
	for _, sub := range subs {
		out[sub.ID] = sub
	}
	return out, nil
}
