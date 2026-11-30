-- TransJakarta GTFS PostgreSQL DDL
-- Database: transjakarta
-- Creates identical relational structures for clean, 10x, and 100x datasets.
-- Safe to run on the currently empty schemas. Does not drop or overwrite data.

-- ============================================================
-- SCHEMA: gtfs_clean
-- ============================================================
CREATE SCHEMA IF NOT EXISTS gtfs_clean;
SET search_path TO gtfs_clean, public;

CREATE TABLE IF NOT EXISTS agency (
    agency_id TEXT PRIMARY KEY,
    agency_name TEXT,
    agency_url TEXT,
    agency_timezone TEXT,
    agency_lang TEXT,
    agency_phone TEXT,
    agency_email TEXT,
    ticketing_deep_link_id TEXT
);

CREATE TABLE IF NOT EXISTS calendar (
    service_id TEXT PRIMARY KEY,
    monday SMALLINT, tuesday SMALLINT, wednesday SMALLINT,
    thursday SMALLINT, friday SMALLINT, saturday SMALLINT, sunday SMALLINT,
    start_date DATE, end_date DATE,
    CHECK (monday IN (0,1) OR monday IS NULL),
    CHECK (tuesday IN (0,1) OR tuesday IS NULL),
    CHECK (wednesday IN (0,1) OR wednesday IS NULL),
    CHECK (thursday IN (0,1) OR thursday IS NULL),
    CHECK (friday IN (0,1) OR friday IS NULL),
    CHECK (saturday IN (0,1) OR saturday IS NULL),
    CHECK (sunday IN (0,1) OR sunday IS NULL)
);

CREATE TABLE IF NOT EXISTS ticketing_deep_links (
    ticketing_deep_link_id TEXT PRIMARY KEY,
    web_url TEXT,
    android_intent_uri TEXT,
    ios_universal_link_url TEXT
);

CREATE TABLE IF NOT EXISTS fare_attributes (
    fare_id TEXT PRIMARY KEY,
    price NUMERIC(12,2),
    currency_type CHAR(3),
    payment_method SMALLINT,
    transfers SMALLINT,
    agency_id TEXT,
    transfer_duration INTEGER,
    CONSTRAINT fk_fare_agency FOREIGN KEY (agency_id) REFERENCES agency(agency_id)
);

CREATE TABLE IF NOT EXISTS routes (
    route_id TEXT PRIMARY KEY,
    agency_id TEXT,
    route_short_name TEXT,
    route_long_name TEXT,
    route_desc TEXT,
    route_type INTEGER,
    route_url TEXT,
    route_color CHAR(6),
    route_text_color CHAR(6),
    route_sort_order INTEGER,
    ticketing_deep_link_id TEXT,
    CONSTRAINT fk_routes_agency FOREIGN KEY (agency_id) REFERENCES agency(agency_id),
    CONSTRAINT fk_routes_deep_link FOREIGN KEY (ticketing_deep_link_id) REFERENCES ticketing_deep_links(ticketing_deep_link_id)
);

CREATE TABLE IF NOT EXISTS shapes_master (
    shape_id TEXT PRIMARY KEY
);

CREATE TABLE IF NOT EXISTS shapes_points (
    shape_id TEXT NOT NULL,
    shape_pt_sequence INTEGER NOT NULL,
    shape_pt_lat DOUBLE PRECISION,
    shape_pt_lon DOUBLE PRECISION,
    shape_dist_traveled DOUBLE PRECISION,
    PRIMARY KEY (shape_id, shape_pt_sequence),
    CONSTRAINT fk_shape_points_master FOREIGN KEY (shape_id) REFERENCES shapes_master(shape_id)
);

CREATE TABLE IF NOT EXISTS stops (
    stop_id TEXT PRIMARY KEY,
    stop_code TEXT,
    stop_name TEXT,
    stop_desc TEXT,
    stop_lat DOUBLE PRECISION,
    stop_lon DOUBLE PRECISION,
    zone_id TEXT,
    stop_url TEXT,
    location_type SMALLINT,
    parent_station TEXT,
    stop_timezone TEXT,
    wheelchair_boarding SMALLINT,
    platform_code TEXT,
    CHECK (stop_lat IS NULL OR stop_lat BETWEEN -90 AND 90),
    CHECK (stop_lon IS NULL OR stop_lon BETWEEN -180 AND 180)
);

CREATE TABLE IF NOT EXISTS trips (
    trip_id TEXT PRIMARY KEY,
    route_id TEXT NOT NULL,
    service_id TEXT NOT NULL,
    trip_headsign TEXT,
    trip_short_name TEXT,
    direction_id SMALLINT,
    block_id TEXT,
    shape_id TEXT,
    wheelchair_accessible SMALLINT,
    bikes_allowed SMALLINT,
    ticketing_trip_id TEXT,
    ticketing_type TEXT,
    CONSTRAINT fk_trips_route FOREIGN KEY (route_id) REFERENCES routes(route_id),
    CONSTRAINT fk_trips_calendar FOREIGN KEY (service_id) REFERENCES calendar(service_id),
    CONSTRAINT fk_trips_shape FOREIGN KEY (shape_id) REFERENCES shapes_master(shape_id)
);

CREATE TABLE IF NOT EXISTS stop_times (
    trip_id TEXT NOT NULL,
    stop_sequence INTEGER NOT NULL,
    stop_id TEXT NOT NULL,
    arrival_time TEXT,
    departure_time TEXT,
    stop_headsign TEXT,
    pickup_type SMALLINT,
    drop_off_type SMALLINT,
    continuous_pickup SMALLINT,
    continuous_drop_off SMALLINT,
    shape_dist_traveled DOUBLE PRECISION,
    timepoint SMALLINT,
    ticketing_type TEXT,
    PRIMARY KEY (trip_id, stop_sequence),
    CONSTRAINT fk_stop_times_trip FOREIGN KEY (trip_id) REFERENCES trips(trip_id),
    CONSTRAINT fk_stop_times_stop FOREIGN KEY (stop_id) REFERENCES stops(stop_id)
);

CREATE TABLE IF NOT EXISTS frequencies (
    trip_id TEXT NOT NULL,
    start_time TEXT NOT NULL,
    end_time TEXT,
    headway_secs INTEGER,
    exact_times SMALLINT,
    PRIMARY KEY (trip_id, start_time),
    CONSTRAINT fk_frequencies_trip FOREIGN KEY (trip_id) REFERENCES trips(trip_id)
);

CREATE TABLE IF NOT EXISTS fare_rules (
    fare_id TEXT NOT NULL,
    route_id TEXT NOT NULL,
    origin_id TEXT,
    destination_id TEXT,
    contains_id TEXT,
    PRIMARY KEY (fare_id, route_id),
    CONSTRAINT fk_fare_rules_fare FOREIGN KEY (fare_id) REFERENCES fare_attributes(fare_id),
    CONSTRAINT fk_fare_rules_route FOREIGN KEY (route_id) REFERENCES routes(route_id)
);

CREATE TABLE IF NOT EXISTS transfers (
    from_stop_id TEXT NOT NULL,
    to_stop_id TEXT NOT NULL,
    transfer_type SMALLINT,
    min_transfer_time INTEGER,
    PRIMARY KEY (from_stop_id, to_stop_id),
    CONSTRAINT fk_transfers_from_stop FOREIGN KEY (from_stop_id) REFERENCES stops(stop_id),
    CONSTRAINT fk_transfers_to_stop FOREIGN KEY (to_stop_id) REFERENCES stops(stop_id)
);

CREATE TABLE IF NOT EXISTS ticketing_identifiers_raw (
    raw_row_id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    ticketing_stop_id TEXT,
    stop_id TEXT,
    agency_id TEXT
);

CREATE TABLE IF NOT EXISTS ticketing_identifiers (
    ticketing_stop_id TEXT NOT NULL,
    stop_id TEXT NOT NULL,
    agency_id TEXT,
    PRIMARY KEY (ticketing_stop_id, stop_id),
    CONSTRAINT fk_ticketing_identifiers_stop FOREIGN KEY (stop_id) REFERENCES stops(stop_id),
    CONSTRAINT fk_ticketing_identifiers_agency FOREIGN KEY (agency_id) REFERENCES agency(agency_id)
);

DO $$ BEGIN
    ALTER TABLE agency ADD CONSTRAINT fk_agency_deep_link
        FOREIGN KEY (ticketing_deep_link_id) REFERENCES ticketing_deep_links(ticketing_deep_link_id);
EXCEPTION WHEN duplicate_object THEN NULL;
END $$;

CREATE INDEX IF NOT EXISTS idx_trips_route_id ON trips(route_id);
CREATE INDEX IF NOT EXISTS idx_trips_service_id ON trips(service_id);
CREATE INDEX IF NOT EXISTS idx_stop_times_stop_id ON stop_times(stop_id);
CREATE INDEX IF NOT EXISTS idx_stop_times_arrival_time ON stop_times(arrival_time);
CREATE INDEX IF NOT EXISTS idx_routes_agency_id ON routes(agency_id);
CREATE INDEX IF NOT EXISTS idx_stops_coordinates ON stops(stop_lat, stop_lon);
CREATE INDEX IF NOT EXISTS idx_shapes_points_shape_id ON shapes_points(shape_id);

-- ============================================================
-- SCHEMA: gtfs_10x
-- ============================================================
CREATE SCHEMA IF NOT EXISTS gtfs_10x;
SET search_path TO gtfs_10x, public;

CREATE TABLE IF NOT EXISTS agency (LIKE gtfs_clean.agency INCLUDING ALL);
CREATE TABLE IF NOT EXISTS calendar (LIKE gtfs_clean.calendar INCLUDING ALL);
CREATE TABLE IF NOT EXISTS ticketing_deep_links (LIKE gtfs_clean.ticketing_deep_links INCLUDING ALL);
CREATE TABLE IF NOT EXISTS fare_attributes (LIKE gtfs_clean.fare_attributes INCLUDING ALL);
CREATE TABLE IF NOT EXISTS routes (LIKE gtfs_clean.routes INCLUDING ALL);
CREATE TABLE IF NOT EXISTS shapes_master (LIKE gtfs_clean.shapes_master INCLUDING ALL);
CREATE TABLE IF NOT EXISTS shapes_points (LIKE gtfs_clean.shapes_points INCLUDING ALL);
CREATE TABLE IF NOT EXISTS stops (LIKE gtfs_clean.stops INCLUDING ALL);
CREATE TABLE IF NOT EXISTS trips (LIKE gtfs_clean.trips INCLUDING ALL);
CREATE TABLE IF NOT EXISTS stop_times (LIKE gtfs_clean.stop_times INCLUDING ALL);
CREATE TABLE IF NOT EXISTS frequencies (LIKE gtfs_clean.frequencies INCLUDING ALL);
CREATE TABLE IF NOT EXISTS fare_rules (LIKE gtfs_clean.fare_rules INCLUDING ALL);
CREATE TABLE IF NOT EXISTS transfers (LIKE gtfs_clean.transfers INCLUDING ALL);
CREATE TABLE IF NOT EXISTS ticketing_identifiers_raw (LIKE gtfs_clean.ticketing_identifiers_raw INCLUDING ALL);
CREATE TABLE IF NOT EXISTS ticketing_identifiers (LIKE gtfs_clean.ticketing_identifiers INCLUDING ALL);

-- LIKE INCLUDING ALL copies columns, defaults, checks, indexes and identity definition.
-- Recreate schema-local foreign keys explicitly.
ALTER TABLE fare_attributes ADD CONSTRAINT fk_fare_agency FOREIGN KEY (agency_id) REFERENCES agency(agency_id);
ALTER TABLE routes ADD CONSTRAINT fk_routes_agency FOREIGN KEY (agency_id) REFERENCES agency(agency_id);
ALTER TABLE routes ADD CONSTRAINT fk_routes_deep_link FOREIGN KEY (ticketing_deep_link_id) REFERENCES ticketing_deep_links(ticketing_deep_link_id);
ALTER TABLE shapes_points ADD CONSTRAINT fk_shape_points_master FOREIGN KEY (shape_id) REFERENCES shapes_master(shape_id);
ALTER TABLE trips ADD CONSTRAINT fk_trips_route FOREIGN KEY (route_id) REFERENCES routes(route_id);
ALTER TABLE trips ADD CONSTRAINT fk_trips_calendar FOREIGN KEY (service_id) REFERENCES calendar(service_id);
ALTER TABLE trips ADD CONSTRAINT fk_trips_shape FOREIGN KEY (shape_id) REFERENCES shapes_master(shape_id);
ALTER TABLE stop_times ADD CONSTRAINT fk_stop_times_trip FOREIGN KEY (trip_id) REFERENCES trips(trip_id);
ALTER TABLE stop_times ADD CONSTRAINT fk_stop_times_stop FOREIGN KEY (stop_id) REFERENCES stops(stop_id);
ALTER TABLE frequencies ADD CONSTRAINT fk_frequencies_trip FOREIGN KEY (trip_id) REFERENCES trips(trip_id);
ALTER TABLE fare_rules ADD CONSTRAINT fk_fare_rules_fare FOREIGN KEY (fare_id) REFERENCES fare_attributes(fare_id);
ALTER TABLE fare_rules ADD CONSTRAINT fk_fare_rules_route FOREIGN KEY (route_id) REFERENCES routes(route_id);
ALTER TABLE transfers ADD CONSTRAINT fk_transfers_from_stop FOREIGN KEY (from_stop_id) REFERENCES stops(stop_id);
ALTER TABLE transfers ADD CONSTRAINT fk_transfers_to_stop FOREIGN KEY (to_stop_id) REFERENCES stops(stop_id);
ALTER TABLE ticketing_identifiers ADD CONSTRAINT fk_ticketing_identifiers_stop FOREIGN KEY (stop_id) REFERENCES stops(stop_id);
ALTER TABLE ticketing_identifiers ADD CONSTRAINT fk_ticketing_identifiers_agency FOREIGN KEY (agency_id) REFERENCES agency(agency_id);
ALTER TABLE agency ADD CONSTRAINT fk_agency_deep_link FOREIGN KEY (ticketing_deep_link_id) REFERENCES ticketing_deep_links(ticketing_deep_link_id);

-- ============================================================
-- SCHEMA: gtfs_100x
-- ============================================================
CREATE SCHEMA IF NOT EXISTS gtfs_100x;
SET search_path TO gtfs_100x, public;

CREATE TABLE IF NOT EXISTS agency (LIKE gtfs_clean.agency INCLUDING ALL);
CREATE TABLE IF NOT EXISTS calendar (LIKE gtfs_clean.calendar INCLUDING ALL);
CREATE TABLE IF NOT EXISTS ticketing_deep_links (LIKE gtfs_clean.ticketing_deep_links INCLUDING ALL);
CREATE TABLE IF NOT EXISTS fare_attributes (LIKE gtfs_clean.fare_attributes INCLUDING ALL);
CREATE TABLE IF NOT EXISTS routes (LIKE gtfs_clean.routes INCLUDING ALL);
CREATE TABLE IF NOT EXISTS shapes_master (LIKE gtfs_clean.shapes_master INCLUDING ALL);
CREATE TABLE IF NOT EXISTS shapes_points (LIKE gtfs_clean.shapes_points INCLUDING ALL);
CREATE TABLE IF NOT EXISTS stops (LIKE gtfs_clean.stops INCLUDING ALL);
CREATE TABLE IF NOT EXISTS trips (LIKE gtfs_clean.trips INCLUDING ALL);
CREATE TABLE IF NOT EXISTS stop_times (LIKE gtfs_clean.stop_times INCLUDING ALL);
CREATE TABLE IF NOT EXISTS frequencies (LIKE gtfs_clean.frequencies INCLUDING ALL);
CREATE TABLE IF NOT EXISTS fare_rules (LIKE gtfs_clean.fare_rules INCLUDING ALL);
CREATE TABLE IF NOT EXISTS transfers (LIKE gtfs_clean.transfers INCLUDING ALL);
CREATE TABLE IF NOT EXISTS ticketing_identifiers_raw (LIKE gtfs_clean.ticketing_identifiers_raw INCLUDING ALL);
CREATE TABLE IF NOT EXISTS ticketing_identifiers (LIKE gtfs_clean.ticketing_identifiers INCLUDING ALL);

ALTER TABLE fare_attributes ADD CONSTRAINT fk_fare_agency FOREIGN KEY (agency_id) REFERENCES agency(agency_id);
ALTER TABLE routes ADD CONSTRAINT fk_routes_agency FOREIGN KEY (agency_id) REFERENCES agency(agency_id);
ALTER TABLE routes ADD CONSTRAINT fk_routes_deep_link FOREIGN KEY (ticketing_deep_link_id) REFERENCES ticketing_deep_links(ticketing_deep_link_id);
ALTER TABLE shapes_points ADD CONSTRAINT fk_shape_points_master FOREIGN KEY (shape_id) REFERENCES shapes_master(shape_id);
ALTER TABLE trips ADD CONSTRAINT fk_trips_route FOREIGN KEY (route_id) REFERENCES routes(route_id);
ALTER TABLE trips ADD CONSTRAINT fk_trips_calendar FOREIGN KEY (service_id) REFERENCES calendar(service_id);
ALTER TABLE trips ADD CONSTRAINT fk_trips_shape FOREIGN KEY (shape_id) REFERENCES shapes_master(shape_id);
ALTER TABLE stop_times ADD CONSTRAINT fk_stop_times_trip FOREIGN KEY (trip_id) REFERENCES trips(trip_id);
ALTER TABLE stop_times ADD CONSTRAINT fk_stop_times_stop FOREIGN KEY (stop_id) REFERENCES stops(stop_id);
ALTER TABLE frequencies ADD CONSTRAINT fk_frequencies_trip FOREIGN KEY (trip_id) REFERENCES trips(trip_id);
ALTER TABLE fare_rules ADD CONSTRAINT fk_fare_rules_fare FOREIGN KEY (fare_id) REFERENCES fare_attributes(fare_id);
ALTER TABLE fare_rules ADD CONSTRAINT fk_fare_rules_route FOREIGN KEY (route_id) REFERENCES routes(route_id);
ALTER TABLE transfers ADD CONSTRAINT fk_transfers_from_stop FOREIGN KEY (from_stop_id) REFERENCES stops(stop_id);
ALTER TABLE transfers ADD CONSTRAINT fk_transfers_to_stop FOREIGN KEY (to_stop_id) REFERENCES stops(stop_id);
ALTER TABLE ticketing_identifiers ADD CONSTRAINT fk_ticketing_identifiers_stop FOREIGN KEY (stop_id) REFERENCES stops(stop_id);
ALTER TABLE ticketing_identifiers ADD CONSTRAINT fk_ticketing_identifiers_agency FOREIGN KEY (agency_id) REFERENCES agency(agency_id);
ALTER TABLE agency ADD CONSTRAINT fk_agency_deep_link FOREIGN KEY (ticketing_deep_link_id) REFERENCES ticketing_deep_links(ticketing_deep_link_id);

RESET search_path;

-- Expected: 3 schemas x 15 tables = 45 tables.
-- Note: the clean dataset also has Data/4_Clean/gtfs_clean/derived/shapes_master.csv.
-- For 10x and 100x, populate shapes_master from DISTINCT shape_id in shapes.csv.
-- Load ticketing_identifiers.csv into ticketing_identifiers_raw first, then deduplicate
-- into ticketing_identifiers after validating the candidate composite key.
