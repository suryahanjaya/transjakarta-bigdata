SELECT
    n.nspname AS schema_name,
    c.relname AS table_name,
    con.contype AS constraint_type,
    COUNT(*) AS total_constraints
FROM pg_constraint con
JOIN pg_class c ON c.oid = con.conrelid
JOIN pg_namespace n ON n.oid = c.relnamespace
WHERE n.nspname IN (
    'gtfs_clean',
    'gtfs_10x',
    'gtfs_100x'
)
GROUP BY n.nspname, c.relname, con.contype
ORDER BY n.nspname, c.relname, con.contype;