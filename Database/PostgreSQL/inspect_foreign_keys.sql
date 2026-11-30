SELECT
    ns.nspname AS schema_name,
    child.relname AS child_table,
    con.conname AS constraint_name,
    parent.relname AS parent_table,
    pg_get_constraintdef(con.oid) AS relationship
FROM pg_constraint con
JOIN pg_class child ON child.oid = con.conrelid
JOIN pg_namespace ns ON ns.oid = child.relnamespace
JOIN pg_class parent ON parent.oid = con.confrelid
WHERE con.contype = 'f'
  AND ns.nspname IN (
      'gtfs_clean',
      'gtfs_10x',
      'gtfs_100x'
  )
ORDER BY ns.nspname, child.relname;