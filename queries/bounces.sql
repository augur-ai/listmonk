-- name: record-bounce
WITH counts AS (
    SELECT COUNT(*) + 1 AS num FROM bounces WHERE subscriber_id = $1 AND type = $3
), recorded AS (
    INSERT INTO bounces (subscriber_id, campaign_id, type, source, meta, created_at)
    SELECT $1, (SELECT id FROM campaigns WHERE uuid = NULLIF($2, '')::uuid), $3, $4, $5, $6
    FROM counts WHERE $7 = 0 OR num <= $7
)
SELECT num FROM counts;

-- name: query-bounces
SELECT COUNT(*) OVER () AS total,
    bounces.id,
    bounces.type,
    bounces.source,
    bounces.meta,
    bounces.created_at,
    bounces.subscriber_id,
    (
        CASE WHEN bounces.campaign_id IS NOT NULL
        THEN JSON_BUILD_OBJECT('id', bounces.campaign_id, 'name', campaigns.name)
        ELSE NULL END
    ) AS campaign
FROM bounces
LEFT JOIN campaigns ON (campaigns.id = bounces.campaign_id)
WHERE ($1 = 0 OR bounces.id = $1)
    AND ($2 = 0 OR bounces.campaign_id = $2)
    AND ($3 = 0 OR bounces.subscriber_id = $3)
    AND ($4 = '' OR bounces.source = $4)
ORDER BY %order% OFFSET $5 LIMIT (CASE WHEN $6 < 1 THEN NULL ELSE $6 END);

-- name: delete-bounces
DELETE FROM bounces WHERE $2 = TRUE OR id = ANY($1);

-- name: delete-bounces-by-subscriber
DELETE FROM bounces WHERE subscriber_id = $1;

-- name: get-bounced-subscriber-ids
SELECT DISTINCT subscriber_id FROM bounces;
