GTFS_CANONICAL_CLEAN_V1
Source ZIP: mdb-1909-202610310101.zip
Source format: GTFS Static TXT, comma-delimited, UTF-8-SIG.

Policy:
1. raw_original contains byte-for-byte copies of the 13 source TXT files.
2. csv contains the 13 canonical source tables as CSV. Only ticketing_identifiers has exact duplicate rows removed (5,079 -> 876). No non-exact row was deleted.
3. derived/shapes_master.csv contains distinct shape_id values from shapes.txt. This supports a valid trips.shape_id reference. The original shapes point table remains unchanged in csv/shapes.csv.
4. Missing values are preserved as missing. No imputation or business-rule assumptions were applied.
5. Time fields are preserved as strings. GTFS times may exceed 24:00:00.
6. Candidate keys are snapshot-level uniqueness checks, not a claim of full semantic validation against every GTFS specification rule.
7. All three target systems must ingest from this same canonical version and apply equivalent query semantics.

Important:
- Do not treat shapes.shape_id as a unique key. Use shapes_master.shape_id as parent and shapes(shape_id, shape_pt_sequence) as the point key.
- ticketing_identifiers: stop_id is unique after exact deduplication in this snapshot; ticketing_stop_id is not unique.
- fare_rules route_id and transfers (from_stop_id,to_stop_id) are unique in this snapshot. Confirm domain semantics before enforcing if required.
