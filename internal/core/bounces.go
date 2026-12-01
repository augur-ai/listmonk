package core

import (
	"context"
	"errors"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"net/http"
	"slices"
	"strings"

	"github.com/knadh/listmonk/models"
	"github.com/labstack/echo/v4"
	"github.com/lib/pq"
)

var bounceQuerySortFields = []string{"email", "campaign_name", "source", "created_at", "type"}

// QueryBounces retrieves paginated bounce entries based on the given params.
// It also returns the total number of bounce records in the DB.
func (c *Core) QueryBounces(campID, subID int, source, orderBy, order string, offset, limit int) ([]models.Bounce, int, error) {
	if !strSliceContains(orderBy, bounceQuerySortFields) {
		orderBy = "created_at"
	}
	if order != SortAsc && order != SortDesc {
		order = SortDesc
	}

	out := []models.Bounce{}
	if orderBy == "campaign_name" {
		orderBy = "campaigns.name"
	}
	stmt := strings.ReplaceAll(c.q.QueryBounces, "%order%", orderBy+" "+order)
	dbOffset, dbLimit := offset, limit
	if orderBy == "email" {
		stmt = strings.ReplaceAll(c.q.QueryBounces, "%order%", "bounces.id")
		dbOffset, dbLimit = 0, 0
	}
	if err := c.db.Select(&out, stmt, 0, campID, subID, source, dbOffset, dbLimit); err != nil {
		c.log.Printf("error fetching bounces: %v", err)
		return nil, 0, echo.NewHTTPError(http.StatusInternalServerError,
			c.i18n.Ts("globals.messages.errorFetching", "name", "{globals.terms.bounce}", "error", pqErrMsg(err)))
	}

	total := 0
	if len(out) > 0 {
		total = out[0].Total
	}

	if err := c.populateBounceSubscribers(out); err != nil {
		return nil, 0, err
	}
	if orderBy == "email" {
		slices.SortStableFunc(out, func(a, b models.Bounce) int {
			if order == SortDesc {
				return strings.Compare(b.Email, a.Email)
			}
			return strings.Compare(a.Email, b.Email)
		})
		out = out[min(offset, len(out)):]
		if limit > 0 {
			out = out[:min(limit, len(out))]
		}
	}
	return out, total, nil
}

// GetBounce retrieves bounce entries based on the given params.
func (c *Core) GetBounce(id int) (models.Bounce, error) {
	var out []models.Bounce
	stmt := strings.ReplaceAll(c.q.QueryBounces, "%order%", "id "+SortAsc)
	if err := c.db.Select(&out, stmt, id, 0, 0, "", 0, 1); err != nil {
		c.log.Printf("error fetching bounces: %v", err)
		return models.Bounce{}, echo.NewHTTPError(http.StatusInternalServerError,
			c.i18n.Ts("globals.messages.errorFetching", "name", "{globals.terms.bounce}", "error", pqErrMsg(err)))
	}

	if len(out) == 0 {
		return models.Bounce{}, echo.NewHTTPError(http.StatusBadRequest,
			c.i18n.Ts("globals.messages.notFound", "name", "{globals.terms.bounce}"))

	}

	if err := c.populateBounceSubscribers(out); err != nil {
		return models.Bounce{}, err
	}
	return out[0], nil
}

// RecordBounce records a new bounce.
func (c *Core) RecordBounce(b models.Bounce) error {
	action, ok := c.consts.BounceActions[b.Type]
	if !ok {
		return echo.NewHTTPError(http.StatusBadRequest, c.i18n.Ts("globals.messages.invalidData")+": "+b.Type)
	}

	id, count, err := c.recordBounce(b, action.Count)
	if err != nil || id == 0 || count < action.Count {
		return err
	}
	switch action.Action {
	case "unsubscribe":
		return c.subs.UnsubscribeAll(context.Background(), id)
	case "blocklist":
		return c.BlocklistSubscribers([]int{id})
	case "delete":
		return c.DeleteSubscribers([]int{id}, nil)
	}
	return nil
}

func (c *Core) RecordDeliveryBounce(b models.Bounce) (int64, int, error) {
	id, count, err := c.recordBounce(b, 0)
	return int64(id), count, err
}

func (c *Core) recordBounce(b models.Bounce, maxCount int) (int, int, error) {
	sub, err := c.subs.Get(context.Background(), b.SubscriberID, b.SubscriberUUID, b.Email)
	if errors.Is(err, mongo.ErrNoDocuments) ||
		(err == nil && sub.Status == models.SubscriberStatusBlockListed) {
		return 0, 0, nil
	}
	if err != nil {
		return 0, 0, err
	}
	tx, err := c.db.Beginx()
	if err != nil {
		return 0, 0, err
	}
	defer tx.Rollback()
	if _, err := tx.Exec("SELECT pg_advisory_xact_lock(620035, $1::int)", sub.ID); err != nil {
		return 0, 0, err
	}
	var count int
	if err := tx.Stmtx(c.q.RecordBounce).Get(&count, sub.ID, b.CampaignUUID, b.Type, b.Source, b.Meta, b.CreatedAt, maxCount); err != nil {
		return 0, 0, err
	}
	return sub.ID, count, tx.Commit()
}

func (c *Core) populateBounceSubscribers(bounces []models.Bounce) error {
	ids := make([]int, 0, len(bounces))
	for _, b := range bounces {
		ids = append(ids, b.SubscriberID)
	}
	subs, err := c.subscribersByID(ids)
	if err != nil {
		return err
	}
	for i := range bounces {
		sub := subs[bounces[i].SubscriberID]
		bounces[i].Email, bounces[i].SubscriberUUID, bounces[i].SubscriberStatus = sub.Email, sub.UUID, sub.Status
	}
	return nil
}

func (c *Core) BlocklistBouncedSubscribers() error {
	var ids []int
	if err := c.q.GetBouncedSubscriberIDs.Select(&ids); err != nil {
		return c.subscriberError("errorFetching", err)
	}
	return c.BlocklistSubscribers(ids)
}

func (c *Core) DeleteSubscriberBounces(id int, uuid string) error {
	if id == 0 {
		resolved, err := c.subscriberID(uuid)
		if err != nil {
			return c.subscriberError("errorFetching", err)
		}
		if resolved == nil {
			return nil
		}
		id = resolved.(int)
	}
	if _, err := c.q.DeleteBouncesBySubscriber.Exec(id); err != nil {
		return c.subscriberError("errorDeleting", err)
	}
	return nil
}

// DeleteBounce deletes a list.
func (c *Core) DeleteBounce(id int) error {
	return c.DeleteBounces([]int{id}, false)
}

// DeleteBounces deletes multiple lists.
func (c *Core) DeleteBounces(ids []int, all bool) error {
	if _, err := c.q.DeleteBounces.Exec(pq.Array(ids), all); err != nil {
		c.log.Printf("error deleting lists: %v", err)
		return echo.NewHTTPError(http.StatusInternalServerError,
			c.i18n.Ts("globals.messages.errorDeleting", "name", "{globals.terms.list}", "error", pqErrMsg(err)))
	}
	return nil
}
