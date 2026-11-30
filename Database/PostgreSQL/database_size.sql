SELECT
    n.nspname AS schema_name,
    pg_size_pretty(
        SUM(pg_total_relation_size(c.oid))
    ) AS total_size,
    SUM(pg_total_relation_size(c.oid)) AS size_bytes
FROM pg_class c
JOIN pg_namespace n
    ON n.oid = c.relnamespace
WHERE n.nspname IN (
    'gtfs_clean',
    'gtfs_10x',
    'gtfs_100x'
)
AND c.relkind IN ('r', 'm')
GROUP BY n.nspname
ORDER BY
    CASE n.nspname
        WHEN 'gtfs_clean' THEN 1
        WHEN 'gtfs_10x' THEN 2
        WHEN 'gtfs_100x' THEN 3
    END;