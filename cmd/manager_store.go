package main

import (
	"context"
	"database/sql"
	"errors"

	"github.com/gofrs/uuid/v5"
	"github.com/jmoiron/sqlx"
	"github.com/knadh/listmonk/internal/core"
	"github.com/knadh/listmonk/internal/manager"
	"github.com/knadh/listmonk/internal/media"
	"github.com/knadh/listmonk/internal/substore"
	"github.com/knadh/listmonk/models"
	"github.com/lib/pq"
)

// store implements DataSource using Postgres campaigns and MongoDB recipients.
type store struct {
	db          *sqlx.DB
	subscribers *substore.Store
	queries     *models.Queries
	core        *core.Core
	media       media.Store
}

type runningCamp struct {
	CampaignType     string        `db:"campaign_type"`
	LastSubscriberID int           `db:"last_subscriber_id"`
	MaxSubscriberID  int           `db:"max_subscriber_id"`
	ExcludeListIDs   pq.Int64Array `db:"exclude_list_ids"`
}

func newManagerStore(db *sqlx.DB, subscribers *substore.Store, q *models.Queries, c *core.Core, m media.Store) *store {
	return &store{
		db: db, subscribers: subscribers,
		queries: q,
		core:    c,
		media:   m,
	}
}

// NextCampaigns resolves each due audience in MongoDB before claiming it in Postgres.
func (s *store) NextCampaigns(currentIDs []int64, sentCounts []int64) ([]*models.Campaign, error) {
	var due []*models.Campaign
	if err := s.queries.NextCampaigns.Select(&due, pq.Int64Array(append([]int64{}, currentIDs...))); err != nil {
		return nil, err
	}
	type plan struct {
		camp         *models.Campaign
		count, maxID int
	}
	plans := make([]plan, 0, len(due))
	for _, c := range due {
		audience, err := s.campaignAudience(c.ID, c.Type, c.ExcludeListIDs)
		if err != nil {
			return nil, err
		}
		count, maxID, err := s.subscribers.AudienceSize(context.Background(), audience)
		if err != nil {
			return nil, err
		}
		plans = append(plans, plan{c, count, maxID})
	}

	tx, err := s.db.Beginx()
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	if len(currentIDs) > 0 {
		if _, err := tx.Stmtx(s.queries.RecordCampaignProgress).Exec(pq.Int64Array(currentIDs), pq.Int64Array(sentCounts)); err != nil {
			return nil, err
		}
	}
	var out []*models.Campaign
	for _, plan := range plans {
		res, err := tx.Stmtx(s.queries.StartCampaignAudience).Exec(plan.camp.ID, plan.count, plan.maxID)
		if err != nil {
			return nil, err
		}
		if n, err := res.RowsAffected(); err != nil {
			return nil, err
		} else if n > 0 {
			plan.camp.ToSend, plan.camp.Status = plan.count, models.CampaignStatusRunning
			out = append(out, plan.camp)
		}
	}
	if err := tx.Commit(); err != nil {
		return nil, err
	}
	return out, nil
}

func (s *store) campaignAudience(id int, typ string, excluded pq.Int64Array) (substore.Audience, error) {
	var lists []struct {
		ID    int `db:"list_id"`
		Optin string
	}
	if err := s.queries.GetCampaignAudienceLists.Select(&lists, id); err != nil {
		return substore.Audience{}, err
	}
	a := substore.Audience{Optin: typ == models.CampaignTypeOptin}
	for _, l := range lists {
		if l.Optin == models.ListOptinDouble {
			a.Double = append(a.Double, l.ID)
		} else {
			a.Single = append(a.Single, l.ID)
		}
	}
	for _, id := range excluded {
		a.Excluded = append(a.Excluded, int(id))
	}
	return a, nil
}

// NextSubscribers fetches a batch ordered by public subscriber ID and records
// its checkpoint in Postgres, where delivery bookkeeping remains.
func (s *store) NextSubscribers(campID, limit int) ([]models.Subscriber, error) {
	var camp runningCamp
	if err := s.queries.GetRunningCampaign.Get(&camp, campID); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, nil
		}
		return nil, err
	}
	audience, err := s.campaignAudience(campID, camp.CampaignType, camp.ExcludeListIDs)
	if err != nil {
		return nil, err
	}
	out, err := s.subscribers.AudienceBatch(context.Background(), audience, camp.LastSubscriberID, camp.MaxSubscriberID, limit)
	if err != nil || len(out) == 0 {
		return nil, err
	}
	res, err := s.queries.AdvanceCampaignCheckpoint.Exec(campID, camp.LastSubscriberID, out[len(out)-1].ID)
	if err != nil {
		return nil, err
	}
	if n, err := res.RowsAffected(); err != nil || n == 0 {
		return nil, err
	}
	return out, nil
}

// GetCampaign fetches a campaign from the database.
func (s *store) GetCampaign(campID int) (*models.Campaign, error) {
	var out = &models.Campaign{}
	err := s.queries.GetCampaign.Get(out, campID, nil, nil, "default")
	return out, err
}

// UpdateCampaignStatus updates a campaign's status.
func (s *store) UpdateCampaignStatus(campID int, status string) error {
	_, err := s.queries.UpdateCampaignStatus.Exec(campID, status)
	return err
}

// UpdateCampaignCounts updates a campaign's status.
func (s *store) UpdateCampaignCounts(campID int, toSend int, sent int, lastSubID int) error {
	_, err := s.queries.UpdateCampaignCounts.Exec(campID, toSend, sent, lastSubID)
	return err
}

// GetAttachment fetches a media attachment blob.
func (s *store) GetAttachment(mediaID int) (models.Attachment, error) {
	m, err := s.core.GetMedia(mediaID, "", "", s.media)
	if err != nil {
		return models.Attachment{}, err
	}

	b, err := s.media.GetBlob(m.URL)
	if err != nil {
		return models.Attachment{}, err
	}

	return models.Attachment{
		Name:    m.Filename,
		Content: b,
		Header:  manager.MakeAttachmentHeader(m.Filename, "base64", m.ContentType),
	}, nil
}

// GetInlineAttachmentByFilename fetches a media item by filename and returns
// it as an inline attachment along with the Content-ID value. The lookup is
// uniform across filesystem and S3 providers because both use the same media
// store interface; the first match for a given filename is returned.
func (s *store) GetInlineAttachmentByFilename(filename string) (models.Attachment, string, error) {
	m, err := s.core.GetMedia(0, "", filename, s.media)
	if err != nil {
		return models.Attachment{}, "", err
	}

	b, err := s.media.GetBlob(m.URL)
	if err != nil {
		return models.Attachment{}, "", err
	}

	cid := manager.MakeContentID(m.Filename)
	return models.Attachment{
		Name:     m.Filename,
		Content:  b,
		Header:   manager.MakeInlineAttachmentHeader(m.Filename, "", m.ContentType, cid),
		IsInline: true,
	}, cid, nil
}

// CreateLink registers a URL with a UUID for tracking clicks and returns the UUID.
func (s *store) CreateLink(url string) (string, error) {
	// Create a new UUID for the URL. If the URL already exists in the DB
	// the UUID in the database is returned.
	uu, err := uuid.NewV4()
	if err != nil {
		return "", err
	}

	var out string
	if err := s.queries.CreateLink.Get(&out, uu, url); err != nil {
		return "", err
	}

	return out, nil
}

// RecordBounce records a bounce event.
func (s *store) RecordBounce(b models.Bounce) (int64, int, error) {
	return s.core.RecordDeliveryBounce(b)
}

func (s *store) BlocklistSubscriber(id int64) error {
	return s.core.BlocklistSubscribers([]int{int(id)})
}

func (s *store) DeleteSubscriber(id int64) error {
	return s.core.DeleteSubscribers([]int{int(id)}, nil)
}
