-- 1. COUNT
EXPLAIN (ANALYZE, BUFFERS)
SELECT COUNT(*)
FROM gtfs_clean.shapes_points;

EXPLAIN (ANALYZE, BUFFERS)
SELECT COUNT(*)
FROM gtfs_10x.shapes_points;

EXPLAIN (ANALYZE, BUFFERS)
SELECT COUNT(*)
FROM gtfs_100x.shapes_points;


-- 2. FILTER
EXPLAIN (ANALYZE, BUFFERS)
SELECT COUNT(*)
FROM gtfs_clean.shapes_points
WHERE shape_pt_lat < -6.2;

EXPLAIN (ANALYZE, BUFFERS)
SELECT COUNT(*)
FROM gtfs_10x.shapes_points
WHERE shape_pt_lat < -6.2;

EXPLAIN (ANALYZE, BUFFERS)
SELECT COUNT(*)
FROM gtfs_100x.shapes_points
WHERE shape_pt_lat < -6.2;


-- 3. AGGREGATION
EXPLAIN (ANALYZE, BUFFERS)
SELECT shape_id, COUNT(*)
FROM gtfs_clean.shapes_points
GROUP BY shape_id;

EXPLAIN (ANALYZE, BUFFERS)
SELECT shape_id, COUNT(*)
FROM gtfs_10x.shapes_points
GROUP BY shape_id;

EXPLAIN (ANALYZE, BUFFERS)
SELECT shape_id, COUNT(*)
FROM gtfs_100x.shapes_points
GROUP BY shape_id;