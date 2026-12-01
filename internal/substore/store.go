// Package substore owns subscriber identities and list memberships in MongoDB.
package substore

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/knadh/listmonk/models"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"go.mongodb.org/mongo-driver/v2/mongo/readconcern"
	"go.mongodb.org/mongo-driver/v2/mongo/writeconcern"
	null "gopkg.in/volatiletech/null.v6"
)

type Store struct {
	client                            *mongo.Client
	subs, memberships, state, cleanup *mongo.Collection
}

type subscriber struct {
	ID        int        `bson:"id"`
	CreatedAt *time.Time `bson:"created_at"`
	UpdatedAt *time.Time `bson:"updated_at"`
	UUID      string     `bson:"uuid"`
	Email     string     `bson:"email"`
	EmailKey  string     `bson:"email_key"`
	Name      string     `bson:"name"`
	Status    string     `bson:"status"`
	Attribs   bson.M     `bson:"attribs"`
}

type Membership struct {
	SubscriberID int         `bson:"subscriber_id" db:"subscriber_id" json:"subscriber_id"`
	ListID       int         `bson:"list_id" db:"list_id" json:"list_id"`
	Status       string      `bson:"status" db:"status" json:"status"`
	CreatedAt    *time.Time  `bson:"created_at" db:"created_at" json:"created_at"`
	UpdatedAt    *time.Time  `bson:"updated_at" db:"updated_at" json:"updated_at"`
	Meta         models.JSON `bson:"meta" db:"meta" json:"meta"`
}

func document(s models.Subscriber) subscriber {
	attrs := bson.M(s.Attribs)
	if attrs == nil {
		attrs = bson.M{}
	}
	return subscriber{s.ID, s.CreatedAt.Ptr(), s.UpdatedAt.Ptr(), s.UUID, s.Email, strings.ToLower(s.Email), s.Name, s.Status, attrs}
}

func (s subscriber) model() models.Subscriber {
	return models.Subscriber{Base: models.Base{ID: s.ID, CreatedAt: null.TimeFromPtr(s.CreatedAt), UpdatedAt: null.TimeFromPtr(s.UpdatedAt)}, UUID: s.UUID, Email: s.Email, Name: s.Name,
		Status: s.Status, Attribs: models.JSON(s.Attribs)}
}

// Open creates the collection indexes before any transactions are run.
func Open(ctx context.Context, uri, database string) (*Store, error) {
	if uri == "" || database == "" {
		return nil, fmt.Errorf("mongo.uri and mongo.database are required")
	}
	client, err := mongo.Connect(options.Client().ApplyURI(uri).SetTimeout(30 * time.Second).
		SetWriteConcern(writeconcern.Majority()).SetBSONOptions(&options.BSONOptions{DefaultDocumentM: true}))
	if err != nil {
		return nil, err
	}
	db := client.Database(database)
	s := &Store{
		client: client, subs: db.Collection("subscribers"), memberships: db.Collection("subscriber_lists"),
		state: db.Collection("subscriber_state"), cleanup: db.Collection("subscriber_history_cleanup"),
	}
	var hello struct {
		SetName string `bson:"setName"`
	}
	err = db.RunCommand(ctx, bson.D{{Key: "hello", Value: 1}}).Decode(&hello)
	if err != nil || hello.SetName == "" {
		_ = s.Close(ctx)
		if err != nil {
			return nil, err
		}
		return nil, fmt.Errorf("subscriber storage requires a MongoDB replica set")
	}
	if _, err = s.subs.Indexes().CreateMany(ctx, []mongo.IndexModel{
		{Keys: bson.D{{Key: "id", Value: 1}}, Options: options.Index().SetUnique(true)},
		{Keys: bson.D{{Key: "uuid", Value: 1}}, Options: options.Index().SetUnique(true)},
		{Keys: bson.D{{Key: "email_key", Value: 1}}, Options: options.Index().SetUnique(true)},
	}); err == nil {
		_, err = s.memberships.Indexes().CreateMany(ctx, []mongo.IndexModel{
			{Keys: bson.D{{Key: "subscriber_id", Value: 1}, {Key: "list_id", Value: 1}}, Options: options.Index().SetUnique(true)},
			{Keys: bson.D{{Key: "list_id", Value: 1}, {Key: "status", Value: 1}, {Key: "subscriber_id", Value: 1}}},
		})
	}
	if err == nil {
		err = db.CreateCollection(ctx, s.cleanup.Name())
		if mongoErr, ok := err.(mongo.CommandError); ok && mongoErr.Code == 48 {
			err = nil // Collection already exists.
		}
	}
	if err != nil {
		_ = s.Close(ctx)
		return nil, err
	}
	return s, nil
}

func (s *Store) Close(ctx context.Context) error { return s.client.Disconnect(ctx) }

func (s *Store) transact(ctx context.Context, fn func(context.Context) error) error {
	session, err := s.client.StartSession()
	if err != nil {
		return err
	}
	defer session.EndSession(ctx)
	_, err = session.WithTransaction(ctx, func(ctx context.Context) (any, error) {
		return nil, fn(ctx)
	}, options.Transaction().SetReadConcern(readconcern.Snapshot()).SetWriteConcern(writeconcern.Majority()))
	return err
}

func in[T int | string](values []T) bson.M {
	if values == nil {
		values = []T{}
	}
	return bson.M{"$in": values}
}

func subscriberKey(id int, uuid, email string) bson.M {
	switch {
	case id > 0:
		return bson.M{"id": id}
	case uuid != "":
		return bson.M{"uuid": strings.ToLower(uuid)}
	default:
		return bson.M{"email_key": strings.ToLower(email)}
	}
}

func (s *Store) Get(ctx context.Context, id int, uuid, email string) (models.Subscriber, error) {
	var sub subscriber
	err := s.subs.FindOne(ctx, subscriberKey(id, uuid, email)).Decode(&sub)
	return sub.model(), err
}

func (s *Store) ByEmail(ctx context.Context, emails []string) (models.Subscribers, error) {
	keys := make([]string, len(emails))
	for i, email := range emails {
		keys[i] = strings.ToLower(email)
	}
	return s.find(ctx, bson.M{"email_key": in(keys)})
}

func (s *Store) ByID(ctx context.Context, ids []int) (models.Subscribers, error) {
	return s.find(ctx, bson.M{"id": in(ids)})
}

func (s *Store) find(ctx context.Context, filter bson.M) (models.Subscribers, error) {
	cur, err := s.subs.Find(ctx, filter)
	if err != nil {
		return nil, err
	}
	return readSubscribers(ctx, cur)
}

func readSubscribers(ctx context.Context, cur *mongo.Cursor) (models.Subscribers, error) {
	var docs []subscriber
	if err := cur.All(ctx, &docs); err != nil {
		return nil, err
	}
	out := make(models.Subscribers, 0, len(docs))
	for _, doc := range docs {
		out = append(out, doc.model())
	}
	return out, nil
}

func (s *Store) Memberships(ctx context.Context, ids []int) ([]Membership, error) {
	var out []Membership
	cur, err := s.memberships.Find(ctx, bson.M{"subscriber_id": in(ids)})
	if err != nil {
		return nil, err
	}
	err = cur.All(ctx, &out)
	return out, err
}
