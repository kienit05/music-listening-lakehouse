# Data profile

Sample: first 500,000 lines of dump 2808 (2026-11-24). Malformed lines: 0.

## Field coverage

| Field | Has value |
|---|---|
| user_name, timestamp, track_name, artist_name, recording_msid | 100% |
| submission_client | 99.87% |
| release_name | 96.02% |
| duration_ms | 53.77% |
| spotify_artist_ids | 45.65% |
| ms_played | 43.82% |
| lastfm_artist_mbid | 35.68% |
| media_player | 7.71% |
| recording_mbid | 0.68% |
| artist_mbids | 0.57% |

## Findings

- Field names are not consistent: `tracknumber`, `trackNumber`, `track_number`.
- Some fields mix types: `tracknumber` is int in 264,709 rows and string in 87 rows. Unused mixed fields are left out of the schema.
- MusicBrainz IDs are rare (<1%). Last.fm MBIDs (~36%) and Spotify artist IDs (~46%) are used as extra identity keys.
- About 45% of rows carry Spotify export fields (`ms_played`, `spotify_*`), which suggests imported listening history (late-arriving data).