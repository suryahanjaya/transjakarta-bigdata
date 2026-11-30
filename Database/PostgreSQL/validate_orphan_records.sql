SELECT
    'gtfs_clean' AS schema_name,
    'stop_times -> trips' AS relationship,
    COUNT(*) AS orphan_records
FROM gtfs_clean.stop_times st
LEFT JOIN gtfs_clean.trips t
    ON st.trip_id = t.trip_id
WHERE t.trip_id IS NULL

UNION ALL

SELECT
    'gtfs_clean',
    'stop_times -> stops',
    COUNT(*)
FROM gtfs_clean.stop_times st
LEFT JOIN gtfs_clean.stops s
    ON st.stop_id = s.stop_id
WHERE s.stop_id IS NULL

UNION ALL

SELECT
    'gtfs_10x',
    'stop_times -> trips',
    COUNT(*)
FROM gtfs_10x.stop_times st
LEFT JOIN gtfs_10x.trips t
    ON st.trip_id = t.trip_id
WHERE t.trip_id IS NULL

UNION ALL

SELECT
    'gtfs_10x',
    'stop_times -> stops',
    COUNT(*)
FROM gtfs_10x.stop_times st
LEFT JOIN gtfs_10x.stops s
    ON st.stop_id = s.stop_id
WHERE s.stop_id IS NULL

UNION ALL

SELECT
    'gtfs_100x',
    'stop_times -> trips',
    COUNT(*)
FROM gtfs_100x.stop_times st
LEFT JOIN gtfs_100x.trips t
    ON st.trip_id = t.trip_id
WHERE t.trip_id IS NULL

UNION ALL

SELECT
    'gtfs_100x',
    'stop_times -> stops',
    COUNT(*)
FROM gtfs_100x.stop_times st
LEFT JOIN gtfs_100x.stops s
    ON st.stop_id = s.stop_id
WHERE s.stop_id IS NULL;