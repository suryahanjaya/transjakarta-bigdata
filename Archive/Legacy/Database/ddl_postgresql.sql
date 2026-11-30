CREATE SCHEMA IF NOT EXISTS gtfs;
SET search_path TO gtfs;

CREATE TABLE agency (
    agency_id TEXT PRIMARY KEY,
    agency_name TEXT,
    agency_url TEXT,
    agency_timezone TEXT,
    agency_lang TEXT,
    agency_phone TEXT,
    agency_email TEXT,
    ticketing_deep_link_id TEXT
);

CREATE TABLE calendar (
    service_id TEXT PRIMARY KEY,
    monday SMALLINT,
    tuesday SMALLINT,
    wednesday SMALLINT,
    thursday SMALLINT,
    friday SMALLINT,
    saturday SMALLINT,
    sunday SMALLINT,
    start_date DATE,
    end_date DATE,
    CHECK (monday IN (0,1) OR monday IS NULL),
    CHECK (tuesday IN (0,1) OR tuesday IS NULL),
    CHECK (wednesday IN (0,1) OR wednesday IS NULL),
    CHECK (thursday IN (0,1) OR thursday IS NULL),
    CHECK (friday IN (0,1) OR friday IS NULL),
    CHECK (saturday IN (0,1) OR saturday IS NULL),
    CHECK (sunday IN (0,1) OR sunday IS NULL)
);

CREATE TABLE ticketing_deep_links (
    ticketing_deep_link_id TEXT PRIMARY KEY,
    web_url TEXT,
    android_intent_uri TEXT,
    ios_universal_link_url TEXT
);

CREATE TABLE fare_attributes (
    fare_id TEXT PRIMARY KEY,
    price NUMERIC(12,2),
    currency_type CHAR(3),
    payment_method SMALLINT,
    transfers SMALLINT,
    agency_id TEXT,
    transfer_duration INTEGER,
    CONSTRAINT fk_fare_agency FOREIGN KEY (agency_id) REFERENCES agency(agency_id)
);

CREATE TABLE routes (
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
    CONSTRAINT fk_routes_deep_link FOREIGN KEY (ticketing_deep_link_id)
        REFERENCES ticketing_deep_links(ticketing_deep_link_id)
);

-- Shape master and point detail are separated so trips.shape_id
-- references a unique parent key.
CREATE TABLE shapes_master (
    shape_id TEXT PRIMARY KEY
);

CREATE TABLE shapes_points (
    shape_id TEXT NOT NULL,
    shape_pt_sequence INTEGER NOT NULL,
    shape_pt_lat DOUBLE PRECISION,
    shape_pt_lon DOUBLE PRECISION,
    shape_dist_traveled DOUBLE PRECISION,
    PRIMARY KEY (shape_id, shape_pt_sequence),
    CONSTRAINT fk_shape_points_master FOREIGN KEY (shape_id)
        REFERENCES shapes_master(shape_id)
);

CREATE TABLE stops (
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

CREATE TABLE trips (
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

CREATE TABLE stop_times (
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

CREATE TABLE frequencies (
    trip_id TEXT NOT NULL,
    start_time TEXT NOT NULL,
    end_time TEXT,
    headway_secs INTEGER,
    exact_times SMALLINT,
    PRIMARY KEY (trip_id, start_time),
    CONSTRAINT fk_frequencies_trip FOREIGN KEY (trip_id) REFERENCES trips(trip_id)
);

CREATE TABLE fare_rules (
    fare_id TEXT NOT NULL,
    route_id TEXT NOT NULL,
    origin_id TEXT,
    destination_id TEXT,
    contains_id TEXT,
    PRIMARY KEY (fare_id, route_id),
    CONSTRAINT fk_fare_rules_fare FOREIGN KEY (fare_id) REFERENCES fare_attributes(fare_id),
    CONSTRAINT fk_fare_rules_route FOREIGN KEY (route_id) REFERENCES routes(route_id)
);

CREATE TABLE transfers (
    from_stop_id TEXT NOT NULL,
    to_stop_id TEXT NOT NULL,
    transfer_type SMALLINT,
    min_transfer_time INTEGER,
    PRIMARY KEY (from_stop_id, to_stop_id),
    CONSTRAINT fk_transfers_from_stop FOREIGN KEY (from_stop_id) REFERENCES stops(stop_id),
    CONSTRAINT fk_transfers_to_stop FOREIGN KEY (to_stop_id) REFERENCES stops(stop_id)
);

-- Raw landing table: retain every source row, including exact duplicates.
CREATE TABLE ticketing_identifiers_raw (
    raw_row_id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    ticketing_stop_id TEXT,
    stop_id TEXT,
    agency_id TEXT
);

-- Clean mapping table: load DISTINCT rows from the raw landing table.
-- Recheck uniqueness on the deduplicated data before enforcing this key.
CREATE TABLE ticketing_identifiers (
    ticketing_stop_id TEXT NOT NULL,
    stop_id TEXT NOT NULL,
    agency_id TEXT,
    PRIMARY KEY (ticketing_stop_id, stop_id),
    CONSTRAINT fk_ticketing_identifiers_stop FOREIGN KEY (stop_id) REFERENCES stops(stop_id),
    CONSTRAINT fk_ticketing_identifiers_agency FOREIGN KEY (agency_id) REFERENCES agency(agency_id)
);

-- Optional FK from agency to ticketing deep link. Add after both tables exist.
ALTER TABLE agency
    ADD CONSTRAINT fk_agency_deep_link
    FOREIGN KEY (ticketing_deep_link_id)
    REFERENCES ticketing_deep_links(ticketing_deep_link_id);

-- Suggested indexes for the project's planned query patterns.
CREATE INDEX idx_trips_route_id ON trips(route_id);
CREATE INDEX idx_trips_service_id ON trips(service_id);
CREATE INDEX idx_stop_times_stop_id ON stop_times(stop_id);
CREATE INDEX idx_stop_times_arrival_time ON stop_times(arrival_time);
CREATE INDEX idx_routes_agency_id ON routes(agency_id);
CREATE INDEX idx_stops_coordinates ON stops(stop_lat, stop_lon);
CREATE INDEX idx_shapes_points_shape_id ON shapes_points(shape_id);
