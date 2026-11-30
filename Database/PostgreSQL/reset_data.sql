DO $$
DECLARE s TEXT;
BEGIN
    FOREACH s IN ARRAY ARRAY['gtfs_clean','gtfs_10x','gtfs_100x'] LOOP
        EXECUTE (
            SELECT 'TRUNCATE TABLE ' ||
                   string_agg(format('%I.%I', schemaname, tablename), ', ') ||
                   ' CASCADE'
            FROM pg_tables
            WHERE schemaname = s
        );
    END LOOP;
END $$;
