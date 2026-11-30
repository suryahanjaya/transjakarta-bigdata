DO $$
DECLARE
    schema_record RECORD;
    table_record RECORD;
BEGIN
    FOR schema_record IN
        SELECT schema_name
        FROM (VALUES
            ('gtfs_clean'),
            ('gtfs_10x'),
            ('gtfs_100x')
        ) AS schemas(schema_name)
    LOOP
        FOR table_record IN
            SELECT tablename
            FROM pg_tables
            WHERE schemaname = schema_record.schema_name
        LOOP
            EXECUTE format(
                'ANALYZE %I.%I',
                schema_record.schema_name,
                table_record.tablename
            );

            RAISE NOTICE 'Analyzed %.%',
                schema_record.schema_name,
                table_record.tablename;
        END LOOP;
    END LOOP;
END $$;