package core

import (
	"context"
	"errors"
	"time"

	"github.com/lib/pq"
)

// RetrySubscriberCleanup completes changes interrupted between the two databases.
func (c *Core) RetrySubscriberCleanup() {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	if err := errors.Join(c.clearListMemberships(ctx), c.clearSubscriberHistory(ctx)); err != nil {
		c.log.Printf("retrying subscriber cleanup: %v", err)
	}
}

func (c *Core) clearListMemberships(ctx context.Context) error {
	for {
		n, err := c.clearListMembershipBatch(ctx)
		if err != nil || n == 0 {
			return err
		}
	}
}

func (c *Core) clearListMembershipBatch(ctx context.Context) (int, error) {
	tx, err := c.db.BeginTxx(ctx, nil)
	if err != nil {
		return 0, err
	}
	defer tx.Rollback()
	var ids []int
	if err := tx.Stmtx(c.q.PendingListMembershipCleanup).SelectContext(ctx, &ids); err != nil {
		return 0, err
	}
	if len(ids) > 0 {
		if err := c.subs.DeleteLists(ctx, ids); err != nil {
			return 0, err
		}
	}
	return len(ids), tx.Commit()
}

func (c *Core) clearSubscriberHistory(ctx context.Context) error {
	for {
		ids, err := c.subs.PendingHistoryCleanup(ctx)
		if err != nil || len(ids) == 0 {
			return err
		}
		if _, err := c.q.ClearSubscriberHistory.ExecContext(ctx, pq.Array(ids)); err != nil {
			return err
		}
		if err := c.subs.FinishHistoryCleanup(ctx, ids); err != nil {
			return err
		}
	}
}
