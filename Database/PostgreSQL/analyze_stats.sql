SELECT
    schemaname,
    relname AS table_name,
    n_live_tup,
    last_analyze,
    last_autoanalyze
FROM pg_stat_user_tables
WHERE schemaname IN (
    'gtfs_clean',
    'gtfs_10x',
    'gtfs_100x'
)
AND relname = 'shapes_points'
ORDER BY schemaname;