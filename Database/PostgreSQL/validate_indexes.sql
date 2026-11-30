SELECT
    schemaname,
    tablename,
    indexname,
    indexdef
FROM pg_indexes
WHERE schemaname IN (
    'gtfs_clean',
    'gtfs_10x',
    'gtfs_100x'
)
ORDER BY schemaname, tablename, indexname;