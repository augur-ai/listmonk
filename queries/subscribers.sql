-- name: subscription-lists
SELECT * FROM lists
WHERE $3 OR CASE WHEN cardinality($1::int[]) > 0 THEN id = ANY($1) ELSE uuid = ANY($2::uuid[]) END
ORDER BY id;

-- name: double-optin-lists
SELECT id FROM lists WHERE optin = 'double';

-- name: lists-for-campaign-uuid
SELECT list_id FROM campaign_lists JOIN campaigns ON campaigns.id = campaign_lists.campaign_id
WHERE campaigns.uuid = $1 AND list_id IS NOT NULL;

-- name: clear-subscriber-history
WITH views AS (
    UPDATE campaign_views SET subscriber_id = NULL WHERE subscriber_id = ANY($1::int[])
), clicks AS (
    UPDATE link_clicks SET subscriber_id = NULL WHERE subscriber_id = ANY($1::int[])
)
DELETE FROM bounces WHERE subscriber_id = ANY($1::int[]);

-- name: export-subscriber-history
WITH views AS (
    SELECT subject AS campaign, COUNT(subscriber_id) AS views FROM campaign_views
    LEFT JOIN campaigns ON campaigns.id = campaign_views.campaign_id
    WHERE subscriber_id = $1 GROUP BY campaigns.id ORDER BY campaigns.id
), clicks AS (
    SELECT url, COUNT(subscriber_id) AS clicks FROM link_clicks
    LEFT JOIN links ON links.id = link_clicks.link_id
    WHERE subscriber_id = $1 GROUP BY links.id ORDER BY links.id
)
SELECT COALESCE((SELECT JSON_AGG(t) FROM views t), '[]') AS campaign_views,
       COALESCE((SELECT JSON_AGG(t) FROM clicks t), '[]') AS link_clicks;

-- name: get-subscriber-activity
-- Gets the subscriber's campaign views and link clicks with detailed information
-- for display in the Activity tab
WITH views AS (
    SELECT
        c.id,
        c.uuid,
        c.name,
        c.subject,
        COUNT(*) as view_count,
        MAX(cv.created_at) as last_viewed_at
    FROM campaign_views cv
    LEFT JOIN campaigns c ON c.id = cv.campaign_id
    WHERE cv.subscriber_id = $1
    GROUP BY c.id, c.uuid, c.name, c.subject
    ORDER BY last_viewed_at DESC
),
clicks AS (
    SELECT
        l.id as link_id,
        l.url,
        c.id as campaign_id,
        c.uuid as campaign_uuid,
        c.name as campaign_name,
        c.subject as campaign_subject,
        COUNT(*) as click_count,
        MAX(lc.created_at) as last_clicked_at
    FROM link_clicks lc
    LEFT JOIN links l ON l.id = lc.link_id
    LEFT JOIN campaigns c ON c.id = lc.campaign_id
    WHERE lc.subscriber_id = $1
    GROUP BY l.id, l.url, c.id, c.uuid, c.name, c.subject
    ORDER BY last_clicked_at DESC
)
SELECT
    COALESCE((SELECT JSON_AGG(v) FROM views v), '[]') as campaign_views,
    COALESCE((SELECT JSON_AGG(c) FROM clicks c), '[]') as link_clicks;
