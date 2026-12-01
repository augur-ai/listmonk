package core

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strings"

	"github.com/knadh/listmonk/internal/substore"
	"github.com/knadh/listmonk/models"
	"github.com/labstack/echo/v4"
	"go.mongodb.org/mongo-driver/v2/mongo"
)

func (c *Core) GetSubscriber(id int, uuid, email string) (models.Subscriber, error) {
	sub, err := c.subs.Get(context.Background(), id, uuid, email)
	if errors.Is(err, mongo.ErrNoDocuments) {
		return models.Subscriber{}, echo.NewHTTPError(http.StatusBadRequest,
			c.i18n.Ts("globals.messages.notFound", "name", fmt.Sprintf("{globals.terms.subscriber} (%d: %s%s)", id, uuid, email)))
	}
	if err != nil {
		return models.Subscriber{}, c.subscriberError("errorFetching", err)
	}
	out := models.Subscribers{sub}
	if err := c.loadMemberships(out); err != nil {
		return models.Subscriber{}, c.subscriberError("errorFetching", err)
	}
	return out[0], nil
}

func (c *Core) HasSubscriberLists(subIDs, listIDs []int) (map[int]bool, error) {
	memberships, err := c.subs.Memberships(context.Background(), subIDs)
	if err != nil {
		return nil, c.subscriberError("errorFetching", err)
	}
	out := make(map[int]bool, len(subIDs))
	for _, m := range memberships {
		if slices.Contains(listIDs, m.ListID) {
			out[m.SubscriberID] = true
		}
	}
	return out, nil
}

func (c *Core) GetSubscribersByEmail(emails []string) (models.Subscribers, error) {
	out, err := c.subs.ByEmail(context.Background(), emails)
	if err != nil {
		return nil, c.subscriberError("errorFetching", err)
	}
	if len(out) == 0 {
		return nil, echo.NewHTTPError(http.StatusBadRequest, c.i18n.T("campaigns.noKnownSubsToTest"))
	}
	if err := c.loadMemberships(out); err != nil {
		return nil, c.subscriberError("errorFetching", err)
	}
	return out, nil
}

func (c *Core) QuerySubscribers(search, query string, listIDs []int, status, order, sort string, offset, limit int) (models.Subscribers, int, error) {
	if !strSliceContains(sort, subQuerySortFields) {
		sort = "id"
	}
	filter, err := c.subscriberFilter(search, query, listIDs, status)
	if err != nil {
		return nil, 0, err
	}
	filter.Sort, filter.Descending = sort, order != SortAsc
	filter.Offset, filter.Limit = offset, limit
	out, total, err := c.subs.Query(context.Background(), filter, true)
	if err == nil {
		err = c.loadMemberships(out)
	}
	if err != nil {
		return nil, 0, c.subscriberError("errorFetching", err)
	}
	return out, total, nil
}

func (c *Core) ExportSubscribers(search, query string, subIDs, listIDs []int, status string, batchSize int) (func() ([]models.SubscriberExport, error), error) {
	filter, err := c.subscriberFilter(search, query, listIDs, status)
	if err != nil {
		return nil, err
	}
	if len(subIDs) > 0 {
		if filter.IDs == nil {
			filter.IDs = subIDs
		} else {
			filter.IDs = slices.DeleteFunc(filter.IDs, func(id int) bool { return !slices.Contains(subIDs, id) })
		}
	}
	filter.Sort, filter.Limit = "id", batchSize
	return func() ([]models.SubscriberExport, error) {
		subs, _, err := c.subs.Query(context.Background(), filter, false)
		if err != nil {
			return nil, c.subscriberError("errorFetching", err)
		}
		var out []models.SubscriberExport
		for _, sub := range subs {
			b, err := json.Marshal(sub.Attribs)
			if err != nil {
				return nil, err
			}
			out = append(out, models.SubscriberExport{Base: sub.Base, UUID: sub.UUID, Email: sub.Email,
				Name: sub.Name, Status: sub.Status, Attribs: string(b)})
			filter.After = sub.ID
		}
		return out, nil
	}, nil
}

func (c *Core) InsertSubscriber(sub models.Subscriber, listIDs []int, listUUIDs []string, preconfirm, assertOptin bool) (models.Subscriber, bool, error) {
	sub.ID = 0
	return c.saveSubscriber(sub, listIDs, listUUIDs, preconfirm, false, assertOptin, nil, false)
}

func (c *Core) UpdateSubscriber(id int, sub models.Subscriber) (models.Subscriber, error) {
	sub.ID = id
	sub.Name = strings.TrimSpace(sub.Name)
	if sub.Attribs == nil {
		sub.Attribs = models.JSON{}
	}
	if _, err := c.subs.Save(context.Background(), sub, substore.WriteOptions{}); err != nil {
		return models.Subscriber{}, c.subscriberError("errorUpdating", err)
	}
	return c.GetSubscriber(id, "", "")
}

func (c *Core) UpdateSubscriberWithLists(id int, sub models.Subscriber, listIDs []int, listUUIDs []string, preconfirm, replaceLists, assertOptin bool, permitted []int, allowResubscribe bool) (models.Subscriber, bool, error) {
	sub.ID = id
	return c.saveSubscriber(sub, listIDs, listUUIDs, preconfirm, replaceLists, assertOptin, permitted, allowResubscribe)
}

func (c *Core) saveSubscriber(sub models.Subscriber, listIDs []int, listUUIDs []string, preconfirm, replaceLists, assertOptin bool, permitted []int, allowResubscribe bool) (models.Subscriber, bool, error) {
	ctx := context.Background()
	status := models.SubscriptionStatusUnconfirmed
	if preconfirm {
		status = models.SubscriptionStatusConfirmed
	}
	sub.Name = strings.TrimSpace(sub.Name)
	if sub.Attribs == nil {
		sub.Attribs = models.JSON{}
	}
	if sub.ID == 0 {
		sub.UUID = ""
	}
	action := "errorUpdating"
	if sub.ID == 0 {
		action = "errorCreating"
	}
	id := 0
	err := c.withSubscriberLists(ctx, listIDs, listUUIDs, func(ids []int) error {
		var err error
		id, err = c.subs.Save(ctx, sub, substore.WriteOptions{
			ListIDs: ids, PermittedListIDs: permitted, SubscriptionStatus: status,
			ReplaceLists: replaceLists, AllowResubscribe: allowResubscribe,
		})
		return err
	})
	if err != nil {
		return models.Subscriber{}, false, c.subscriberError(action, err)
	}
	out, err := c.GetSubscriber(id, "", "")
	if err != nil {
		return models.Subscriber{}, false, err
	}
	if !preconfirm && c.consts.SendOptinConfirmation {
		num, err := c.h.SendOptinConfirmation(out, listIDs)
		if assertOptin && err != nil {
			return out, false, err
		}
		return out, num > 0, nil
	}
	return out, false, nil
}

func (c *Core) BlocklistSubscribers(ids []int) error {
	if err := c.subs.Blocklist(context.Background(), ids); err != nil {
		return c.subscriberError("errorUpdating", err)
	}
	return nil
}

func (c *Core) BlocklistSubscribersByQuery(search, query string, listIDs []int, status string) error {
	return c.forMatchingSubscribers(search, query, listIDs, status, c.BlocklistSubscribers)
}

func (c *Core) DeleteSubscribers(ids []int, uuids []string) error {
	_, err := c.deleteSubscribers(ids, uuids, "", false)
	return err
}

func (c *Core) DeleteSubscribersByQuery(search, query string, listIDs []int, status string) error {
	return c.forMatchingSubscribers(search, query, listIDs, status, func(ids []int) error {
		return c.DeleteSubscribers(ids, nil)
	})
}

func (c *Core) DeleteOrphanSubscribers() (int, error) {
	return c.deleteSubscribers(nil, nil, "", true)
}

func (c *Core) DeleteBlocklistedSubscribers() (int, error) {
	return c.deleteSubscribers(nil, nil, models.SubscriberStatusBlockListed, false)
}

func (c *Core) deleteSubscribers(ids []int, uuids []string, status string, orphan bool) (int, error) {
	n, err := c.subs.Delete(context.Background(), ids, uuids, status, orphan)
	if err != nil {
		return n, c.subscriberError("errorDeleting", err)
	}
	if err := c.clearSubscriberHistory(context.Background()); err != nil {
		return n, c.subscriberError("errorDeleting", err)
	}
	return n, nil
}

func (c *Core) forMatchingSubscribers(search, query string, listIDs []int, status string, apply func([]int) error) error {
	filter, err := c.subscriberFilter(search, query, listIDs, status)
	if err != nil {
		return err
	}
	filter.Sort, filter.Limit = "id", 1000
	for {
		subs, _, err := c.subs.Query(context.Background(), filter, false)
		if err != nil {
			return c.subscriberError("errorFetching", err)
		}
		if len(subs) == 0 {
			return nil
		}
		filter.After = subs[len(subs)-1].ID
		if err := apply(subs.GetIDs()); err != nil {
			return err
		}
	}
}

func (c *Core) subscriberError(action string, err error) error {
	if mongo.IsDuplicateKeyError(err) {
		return echo.NewHTTPError(http.StatusConflict, c.i18n.T("subscribers.emailExists"))
	}
	c.log.Printf("subscriber %s: %v", action, err)
	return echo.NewHTTPError(http.StatusInternalServerError,
		c.i18n.Ts("globals.messages."+action, "name", "{globals.terms.subscribers}", "error", err.Error()))
}

func (c *Core) subscriberID(uuid string) (any, error) {
	if uuid == "" {
		return nil, nil
	}
	sub, err := c.subs.Get(context.Background(), 0, uuid, "")
	if errors.Is(err, mongo.ErrNoDocuments) {
		return nil, nil
	}
	return sub.ID, err
}
