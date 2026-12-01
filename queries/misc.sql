-- name: get-dashboard-charts
SELECT data FROM mat_dashboard_charts;

-- name: get-dashboard-counts
SELECT JSON_BUILD_OBJECT(
    'lists', JSON_BUILD_OBJECT(
        'total', (SELECT COUNT(*) FROM lists),
        'private', (SELECT COUNT(*) FROM lists WHERE type = 'private'),
        'public', (SELECT COUNT(*) FROM lists WHERE type = 'public'),
        'optin_single', (SELECT COUNT(*) FROM lists WHERE optin = 'single'),
        'optin_double', (SELECT COUNT(*) FROM lists WHERE optin = 'double')
    ),
    'campaigns', JSON_BUILD_OBJECT(
        'total', (SELECT COUNT(*) FROM campaigns),
        'by_status', (SELECT JSON_OBJECT_AGG(status, num) FROM (SELECT status, COUNT(*) AS num FROM campaigns GROUP BY status) r)
    ),
    'messages', (SELECT SUM(sent) FROM campaigns)
);

-- name: get-settings
SELECT JSON_OBJECT_AGG(key, value) AS settings FROM (SELECT * FROM settings ORDER BY key) t;

-- name: update-settings
UPDATE settings AS s SET value = c.value
    -- For each key in the incoming JSON map, update the row with the key and its value.
    FROM(SELECT * FROM JSONB_EACH($1)) AS c(key, value) WHERE s.key = c.key;

-- name: update-settings-by-key
UPDATE settings SET value = $2, updated_at = NOW() WHERE key = $1;

-- name: get-db-info
SELECT JSON_BUILD_OBJECT('version', (SELECT VERSION()),
                        'size_mb', (SELECT ROUND(pg_database_size((SELECT CURRENT_DATABASE()))/(1024^2)))) AS info;
