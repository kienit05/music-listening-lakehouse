SELECT 'fact_user_key_missing_in_dim' AS check_name, COUNT(*) AS violations
FROM music.fact_listens f LEFT JOIN music.dim_user d USING (user_key)
WHERE d.user_key IS NULL
UNION ALL
SELECT 'fact_client_key_missing_in_dim', COUNT(*)
FROM music.fact_listens f LEFT JOIN music.dim_client d USING (client_key)
WHERE d.client_key IS NULL
UNION ALL
SELECT 'fact_artist_key_missing_in_dim', COUNT(*)
FROM music.fact_listens f LEFT JOIN music.dim_artist d USING (artist_key)
WHERE d.artist_key IS NULL
UNION ALL
SELECT 'fact_track_key_missing_in_dim', COUNT(*)
FROM music.fact_listens f LEFT JOIN music.dim_track d USING (track_key)
WHERE d.track_key IS NULL
UNION ALL
SELECT 'fact_release_key_missing_in_dim', COUNT(*)
FROM music.fact_listens f LEFT JOIN music.dim_release d USING (release_key)
WHERE d.release_key IS NULL
UNION ALL
SELECT 'dim_track_artist_missing_in_dim_artist', COUNT(*)
FROM music.dim_track t LEFT JOIN music.dim_artist a USING (artist_key)
WHERE a.artist_key IS NULL
UNION ALL
SELECT 'dim_track_duplicate_keys', COUNT(*) - COUNT(DISTINCT track_key)
FROM music.dim_track
UNION ALL
SELECT 'dim_release_duplicate_keys', COUNT(*) - COUNT(DISTINCT release_key)
FROM music.dim_release
UNION ALL
SELECT 'dim_artist_duplicate_keys', COUNT(*) - COUNT(DISTINCT artist_key)
FROM music.dim_artist
UNION ALL
SELECT 'fact_negative_arrival_lag', COUNTIF(arrival_lag_days < 0)
FROM music.fact_listens
UNION ALL
SELECT 'fact_backfill_flag_inconsistent', COUNTIF(is_backfill != (arrival_lag_days > 7))
FROM music.fact_listens
UNION ALL
SELECT 'fact_date_differs_from_timestamp', COUNTIF(listened_date != DATE(listened_ts))
FROM music.fact_listens
ORDER BY check_name