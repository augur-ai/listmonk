package core

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"time"

	"github.com/knadh/listmonk/internal/substore"
	"github.com/knadh/listmonk/models"
	"github.com/labstack/echo/v4"
	"github.com/lib/pq"
	"go.mongodb.org/mongo-driver/v2/mongo"
	null "gopkg.in/volatiletech/null.v6"
)

type subscriberList struct {
	models.List
	Meta models.JSON `json:"subscription_meta,omitempty"`
}

func (c *Core) loadMemberships(subs models.Subscribers) error {
	if len(subs) == 0 {
		return nil
	}
	memberships, err := c.subs.Memberships(context.Background(), subs.GetIDs())
	if err != nil {
		return err
	}
	lists := make(map[int]models.List)
	for _, m := range memberships {
		lists[m.ListID] = models.List{}
	}
	ids := make([]int, 0, len(lists))
	for id := range lists {
		ids = append(ids, id)
	}
	records, err := c.subscriptionLists(ids, nil, false)
	if err != nil {
		return err
	}
	clear(lists)
	for _, l := range records {
		lists[l.ID] = l
	}
	bySubscriber := make(map[int][]subscriberList)
	for _, m := range memberships {
		if l, ok := lists[m.ListID]; ok {
			bySubscriber[m.SubscriberID] = append(bySubscriber[m.SubscriberID], subscriberList{applyMembership(l, m), m.Meta})
		}
	}
	for i, sub := range subs {
		ll := bySubscriber[sub.ID]
		if ll == nil {
			ll = []subscriberList{}
		}
		b, err := json.Marshal(ll)
		if err != nil {
			return err
		}
		subs[i].Lists = b
	}
	return nil
}

func applyMembership(l models.List, m substore.Membership) models.List {
	l.SubscriptionStatus = m.Status
	l.SubscriptionCreatedAt = null.TimeFromPtr(m.CreatedAt)
	l.SubscriptionUpdatedAt = null.TimeFromPtr(m.UpdatedAt)
	return l
}

func (c *Core) subscriptionLists(ids []int, uuids []string, all bool) ([]models.List, error) {
	out := []models.List{}
	err := c.q.SubscriptionLists.Select(&out, pq.Array(ids), pq.Array(uuids), all)
	return out, err
}

func (c *Core) withSubscriberLists(ctx context.Context, ids []int, uuids []string, fn func([]int) error) error {
	if len(ids) == 0 && len(uuids) == 0 {
		return fn(nil)
	}
	tx, err := c.db.BeginTxx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var resolved []int
	// Hold row locks through the Mongo write so concurrent list deletion can
	// remove memberships after the last writer finishes.
	if err := tx.SelectContext(ctx, &resolved, `
		SELECT id FROM lists WHERE CASE WHEN cardinality($1::int[]) > 0
			THEN id = ANY($1) ELSE uuid = ANY($2::uuid[]) END
		ORDER BY id FOR KEY SHARE
	`, pq.Array(ids), pq.Array(uuids)); err != nil {
		return err
	}
	return fn(resolved)
}

func (c *Core) GetSubscriberLists(id int, uuid string, ids []int, uuids []string, status, optin string) ([]models.List, error) {
	sub, err := c.subs.Get(context.Background(), id, uuid, "")
	if errors.Is(err, mongo.ErrNoDocuments) {
		return []models.List{}, nil
	}
	if err != nil {
		return nil, err
	}
	lists, err := c.getSubscriberLists(sub.ID, ids, uuids, status)
	if optin != "" {
		lists = slices.DeleteFunc(lists, func(l models.List) bool { return l.Optin != optin })
	}
	return lists, err
}

func (c *Core) getSubscriberLists(id int, ids []int, uuids []string, status string) ([]models.List, error) {
	ms, err := c.subs.Memberships(context.Background(), []int{id})
	if err != nil {
		return nil, err
	}
	memberships := make(map[int]substore.Membership, len(ms))
	memberIDs := make([]int, 0, len(ms))
	for _, m := range ms {
		if status == "" || status == m.Status {
			memberships[m.ListID] = m
			memberIDs = append(memberIDs, m.ListID)
		}
	}
	if len(ids) == 0 && len(uuids) == 0 {
		ids = memberIDs
	}
	lists, err := c.subscriptionLists(ids, uuids, false)
	if err != nil {
		return nil, err
	}
	out := []models.List{}
	for _, l := range lists {
		if m, ok := memberships[l.ID]; ok {
			out = append(out, applyMembership(l, m))
		}
	}
	return out, nil
}

func (c *Core) GetSubscriptions(id int, uuid string, all bool) ([]models.Subscription, error) {
	ctx := context.Background()
	sub, err := c.subs.Get(ctx, id, uuid, "")
	if err != nil && !errors.Is(err, mongo.ErrNoDocuments) {
		return nil, c.subscriberError("errorFetching", err)
	}
	ms, err := c.subs.Memberships(ctx, []int{sub.ID})
	if err != nil {
		return nil, c.subscriberError("errorFetching", err)
	}
	memberships := make(map[int]substore.Membership, len(ms))
	ids := make([]int, 0, len(ms))
	for _, m := range ms {
		memberships[m.ListID] = m
		ids = append(ids, m.ListID)
	}
	lists, err := c.subscriptionLists(ids, nil, all)
	if err != nil {
		return nil, c.subscriberError("errorFetching", err)
	}
	out := make([]models.Subscription, 0, len(lists))
	for _, l := range lists {
		s := models.Subscription{List: l}
		if m, ok := memberships[l.ID]; ok {
			s.SubscriptionStatus = null.StringFrom(m.Status)
			if m.CreatedAt != nil {
				s.SubscriptionCreatedAt = null.StringFrom(m.CreatedAt.Format(time.RFC3339Nano))
			}
			s.Meta, err = json.Marshal(m.Meta)
			if err != nil {
				return nil, c.subscriberError("errorFetching", err)
			}
		}
		out = append(out, s)
	}
	return out, nil
}

func (c *Core) AddSubscriptions(ids, listIDs []int, status string) error {
	switch status {
	case "", models.SubscriptionStatusUnconfirmed, models.SubscriptionStatusConfirmed, models.SubscriptionStatusUnsubscribed:
	default:
		return echo.NewHTTPError(http.StatusBadRequest, c.i18n.T("globals.messages.invalidData"))
	}
	ctx := context.Background()
	if err := c.withSubscriberLists(ctx, listIDs, nil, func(lists []int) error {
		return c.subs.AddMemberships(ctx, ids, lists, status)
	}); err != nil {
		return c.subscriberError("errorUpdating", err)
	}
	return nil
}

func (c *Core) AddSubscriptionsByQuery(search, query string, sources, targets []int, status, subStatus string) error {
	return c.forMatchingSubscribers(search, query, sources, subStatus, func(ids []int) error {
		return c.AddSubscriptions(ids, targets, status)
	})
}

func (c *Core) DeleteSubscriptions(ids, listIDs []int) error {
	if err := c.subs.DeleteMemberships(context.Background(), ids, listIDs); err != nil {
		return c.subscriberError("errorUpdating", err)
	}
	return nil
}

func (c *Core) DeleteSubscriptionsByQuery(search, query string, sources, targets []int, status string) error {
	return c.forMatchingSubscribers(search, query, sources, status, func(ids []int) error {
		return c.DeleteSubscriptions(ids, targets)
	})
}

func (c *Core) UnsubscribeLists(ids, listIDs []int, uuids []string) error {
	if len(listIDs) == 0 && len(uuids) > 0 {
		lists, err := c.subscriptionLists(nil, uuids, false)
		if err != nil {
			return c.subscriberError("errorUpdating", err)
		}
		for _, l := range lists {
			listIDs = append(listIDs, l.ID)
		}
	}
	if err := c.subs.Unsubscribe(context.Background(), ids, listIDs); err != nil {
		return c.subscriberError("errorUpdating", err)
	}
	return nil
}

func (c *Core) UnsubscribeListsByQuery(search, query string, sources, targets []int, status string) error {
	return c.forMatchingSubscribers(search, query, sources, status, func(ids []int) error {
		return c.UnsubscribeLists(ids, targets, nil)
	})
}

func (c *Core) DeleteUnconfirmedSubscriptions(before time.Time) (int, error) {
	var ids []int
	if err := c.q.DoubleOptinLists.Select(&ids); err != nil {
		return 0, c.subscriberError("errorDeleting", err)
	}
	n, err := c.subs.DeleteUnconfirmed(context.Background(), ids, before)
	if err != nil {
		return 0, c.subscriberError("errorDeleting", err)
	}
	return n, nil
}

func (c *Core) ConfirmOptionSubscription(uuid string, uuids []string, meta models.JSON) error {
	ctx := context.Background()
	sub, err := c.subs.Get(ctx, 0, uuid, "")
	if errors.Is(err, mongo.ErrNoDocuments) {
		return nil
	}
	if err != nil {
		return c.subscriberError("errorUpdating", err)
	}
	lists, err := c.subscriptionLists(nil, uuids, false)
	if err != nil {
		return c.subscriberError("errorUpdating", err)
	}
	ids := make([]int, 0, len(lists))
	for _, l := range lists {
		ids = append(ids, l.ID)
	}
	if err := c.subs.Confirm(ctx, sub.ID, ids, meta); err != nil {
		return c.subscriberError("errorUpdating", err)
	}
	return nil
}

func (c *Core) UnsubscribeByCampaign(subUUID, campUUID string, blocklist bool) error {
	id, err := c.subscriberID(subUUID)
	if err != nil {
		return c.subscriberError("errorUpdating", err)
	}
	if id == nil {
		return nil
	}
	if blocklist {
		return c.BlocklistSubscribers([]int{id.(int)})
	}
	var lists []int
	if err := c.q.ListsForCampaignUUID.Select(&lists, campUUID); err != nil {
		return c.subscriberError("errorUpdating", err)
	}
	return c.UnsubscribeLists([]int{id.(int)}, lists, nil)
}

func (c *Core) SaveImportedSubscriber(ctx context.Context, sub models.Subscriber, lists []int, opt substore.WriteOptions) (int, []int, error) {
	var id int
	distinct := make(map[int]struct{}, len(lists))
	for _, listID := range lists {
		distinct[listID] = struct{}{}
	}
	err := c.withSubscriberLists(ctx, lists, nil, func(ids []int) error {
		if len(ids) != len(distinct) {
			return fmt.Errorf("one or more import lists no longer exist")
		}
		opt.ListIDs = ids
		var err error
		id, err = c.subs.Save(ctx, sub, opt)
		return err
	})
	return id, opt.ListIDs, err
}
