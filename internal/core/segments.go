package core

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"net/http"
	"slices"
	"strings"

	"github.com/knadh/listmonk/internal/substore"
	"github.com/labstack/echo/v4"
	"github.com/lib/pq"
	pgquery "github.com/wasilibs/go-pgquery"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
)

func (c *Core) subscriberFilter(search, query string, lists []int, status string) (substore.Filter, error) {
	filter := substore.Filter{Search: search, ListIDs: lists, MembershipStatus: status}
	query = strings.TrimSpace(query)
	if query == "" {
		return filter, nil
	}
	ids, err := c.matchSegment(query, lists, status)
	if err != nil {
		return filter, echo.NewHTTPError(http.StatusBadRequest, c.i18n.Ts("subscribers.errorPreparingQuery", "error", err.Error()))
	}
	filter.IDs = ids
	return filter, nil
}

// PostgreSQL evaluates existing segment expressions against statement-local
// relations populated from MongoDB. No subscriber data is persisted in Postgres.
func (c *Core) matchSegment(expr string, lists []int, status string) ([]int, error) {
	if err := validateSegment(expr); err != nil {
		return nil, err
	}
	ctx := context.Background()
	subs, memberships, err := c.subs.SegmentationSnapshot(ctx)
	if err != nil {
		return nil, err
	}
	if memberships == nil {
		memberships = []substore.Membership{}
	}
	profiles, err := json.Marshal(subs)
	if err != nil {
		return nil, err
	}
	rows, err := json.Marshal(memberships)
	if err != nil {
		return nil, err
	}
	tx, err := c.db.BeginTxx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	if _, err := tx.Exec("SET LOCAL statement_timeout = '15s'"); err != nil {
		return nil, err
	}
	ids := []int{}
	err = tx.Select(&ids, `
		WITH subscribers AS (
			SELECT * FROM jsonb_to_recordset($1::jsonb) AS s(
				id int, uuid uuid, email text, name text, status subscriber_status, attribs jsonb,
				created_at timestamptz, updated_at timestamptz)
		), subscriber_lists AS (
			SELECT * FROM jsonb_to_recordset($2::jsonb) AS m(
				subscriber_id int, list_id int, status subscription_status, meta jsonb,
				created_at timestamptz, updated_at timestamptz)
		)
		SELECT DISTINCT subscribers.id FROM subscribers
		LEFT JOIN subscriber_lists ON subscriber_id = subscribers.id
			AND (COALESCE(cardinality($3::int[]), 0) = 0 OR list_id = ANY($3))
			AND ($4 = '' OR subscriber_lists.status = NULLIF($4, '')::subscription_status)
		WHERE (COALESCE(cardinality($3::int[]), 0) = 0 OR list_id IS NOT NULL) AND (
	`+expr+"\n)", string(profiles), string(rows), pq.Array(lists), status)
	return ids, err
}

func validateSegment(expr string) error {
	tree, err := pgquery.Parse("SELECT 1 WHERE (\n" + expr + "\n)")
	if err != nil {
		return err
	}
	if len(tree.Stmts) != 1 {
		return fmt.Errorf("expected one SQL condition")
	}
	selectStmt := tree.Stmts[0].Stmt.GetSelectStmt()
	if selectStmt == nil || selectStmt.WhereClause == nil {
		return fmt.Errorf("expected a SQL condition")
	}
	where := selectStmt.WhereClause
	selectStmt.WhereClause = nil
	base, err := pgquery.Parse("SELECT 1")
	if err != nil {
		return err
	}
	if !proto.Equal(selectStmt, base.Stmts[0].Stmt.GetSelectStmt()) {
		return fmt.Errorf("expected a SQL condition")
	}
	return validateSegmentNode(where.ProtoReflect())
}

func validateSegmentNode(node protoreflect.Message) error {
	var invalid error
	field := func(name protoreflect.Name) protoreflect.Value {
		return node.Get(node.Descriptor().Fields().ByName(name))
	}
	switch node.Descriptor().Name() {
	case "RangeVar":
		name := field("relname").String()
		if field("schemaname").String() != "" || field("catalogname").String() != "" ||
			!slices.Contains([]string{"subscribers", "subscriber_lists", "lists", "campaigns", "campaign_lists",
				"campaign_views", "links", "link_clicks", "bounces"}, name) {
			return fmt.Errorf("relation %q is not allowed in subscriber segments", name)
		}
	case "FuncCall":
		names := field("funcname").List()
		if names.Len() < 1 || names.Len() > 2 ||
			(names.Len() == 2 && segmentName(names.Get(0).Message()) != "pg_catalog") {
			return fmt.Errorf("only Postgres built-in functions are allowed in subscriber segments")
		}
		fn := segmentName(names.Get(names.Len() - 1).Message())
		if !slices.Contains([]string{"now", "lower", "upper", "trim", "btrim", "ltrim", "rtrim", "length", "substring",
			"position", "concat", "concat_ws", "split_part", "replace", "regexp_replace", "regexp_match", "regexp_matches",
			"date_part", "date_trunc", "age", "extract", "make_interval", "count", "sum", "min", "max", "avg", "array_agg",
			"jsonb_extract_path", "jsonb_extract_path_text", "jsonb_array_length", "jsonb_typeof", "to_jsonb", "to_tsvector", "to_tsquery"}, fn) {
			return fmt.Errorf("function %q is not allowed in subscriber segments", fn)
		}
	case "A_Expr":
		if field("name").List().Len() > 1 {
			return fmt.Errorf("qualified operators are not allowed in subscriber segments")
		}
	case "InsertStmt", "UpdateStmt", "DeleteStmt", "MergeStmt", "IntoClause":
		return fmt.Errorf("subscriber segments are read-only")
	}
	node.Range(func(f protoreflect.FieldDescriptor, v protoreflect.Value) bool {
		if f.Message() == nil {
			return true
		}
		if f.IsList() {
			list := v.List()
			for i := 0; i < list.Len() && invalid == nil; i++ {
				invalid = validateSegmentNode(list.Get(i).Message())
			}
		} else {
			invalid = validateSegmentNode(v.Message())
		}
		return invalid == nil
	})
	return invalid
}

func segmentName(node protoreflect.Message) string {
	field := node.Descriptor().Fields().ByName("string")
	if !node.Has(field) {
		return ""
	}
	value := node.Get(field).Message()
	return value.Get(value.Descriptor().Fields().ByName("sval")).String()
}
