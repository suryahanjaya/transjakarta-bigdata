SELECT
    schemaname,
    relname AS table_name,
    n_live_tup AS estimated_rows
FROM pg_stat_user_tables
WHERE schemaname IN (
    'gtfs_clean',
    'gtfs_10x',
    'gtfs_100x'
)
ORDER BY schemaname, relname;