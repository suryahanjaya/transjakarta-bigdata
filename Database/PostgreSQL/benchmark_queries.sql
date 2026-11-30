
-- =====================================================
-- POSTGRESQL BENCHMARK
-- Dataset: clean, 10x, 100x
-- Metrics: Execution Time, Planning Time, Buffers
-- =====================================================

-- =====================================================
-- TEST 1: SIMPLE SELECT
-- Mengukur pembacaan data
-- =====================================================

EXPLAIN (ANALYZE, BUFFERS)
SELECT *
FROM gtfs_clean.trips;

EXPLAIN (ANALYZE, BUFFERS)
SELECT *
FROM gtfs_10x.trips;

EXPLAIN (ANALYZE, BUFFERS)
SELECT *
FROM gtfs_100x.trips;


-- =====================================================
-- TEST 2: INDEXED SEARCH
-- Pencarian berdasarkan route_id
-- =====================================================

EXPLAIN (ANALYZE, BUFFERS)
SELECT *
FROM gtfs_clean.trips
WHERE route_id = (
    SELECT route_id
    FROM gtfs_clean.trips
    LIMIT 1
);

EXPLAIN (ANALYZE, BUFFERS)
SELECT *
FROM gtfs_10x.trips
WHERE route_id = (
    SELECT route_id
    FROM gtfs_10x.trips
    LIMIT 1
);

EXPLAIN (ANALYZE, BUFFERS)
SELECT *
FROM gtfs_100x.trips
WHERE route_id = (
    SELECT route_id
    FROM gtfs_100x.trips
    LIMIT 1
);


-- =====================================================
-- TEST 3: JOIN
-- Mengukur performa relasi tabel
-- =====================================================

EXPLAIN (ANALYZE, BUFFERS)
SELECT
    t.trip_id,
    t.route_id,
    r.route_short_name,
    t.service_id
FROM gtfs_clean.trips t
JOIN gtfs_clean.routes r
    ON t.route_id = r.route_id;

EXPLAIN (ANALYZE, BUFFERS)
SELECT
    t.trip_id,
    t.route_id,
    r.route_short_name,
    t.service_id
FROM gtfs_10x.trips t
JOIN gtfs_10x.routes r
    ON t.route_id = r.route_id;

EXPLAIN (ANALYZE, BUFFERS)
SELECT
    t.trip_id,
    t.route_id,
    r.route_short_name,
    t.service_id
FROM gtfs_100x.trips t
JOIN gtfs_100x.routes r
    ON t.route_id = r.route_id;


-- =====================================================
-- TEST 4: AGGREGATION
-- Mengukur COUNT dan GROUP BY
-- =====================================================

EXPLAIN (ANALYZE, BUFFERS)
SELECT
    route_id,
    COUNT(*) AS total_trips
FROM gtfs_clean.trips
GROUP BY route_id;

EXPLAIN (ANALYZE, BUFFERS)
SELECT
    route_id,
    COUNT(*) AS total_trips
FROM gtfs_10x.trips
GROUP BY route_id;

EXPLAIN (ANALYZE, BUFFERS)
SELECT
    route_id,
    COUNT(*) AS total_trips
FROM gtfs_100x.trips
GROUP BY route_id;
