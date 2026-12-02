"""Explicit Spark schema for one ListenBrainz listen (one JSON line).

Only fields we use are declared. Spark ignores the rest, so unused
mixed-type fields (tracknumber, discnumber, ...) cannot break a row.
"""
from pyspark.sql.types import ArrayType, LongType, StringType, StructField, StructType


def _s(name):
    return StructField(name, StringType())


def _l(name):
    return StructField(name, LongType())


def _a(name):
    return StructField(name, ArrayType(StringType()))


ADDITIONAL_INFO = StructType([
    # client / player
    _s("submission_client"), _s("submission_client_version"),
    _s("media_player"), _s("music_service"), _s("music_service_name"), _s("origin_url"),
    # durations
    _l("duration_ms"), _l("duration"), _l("ms_played"),
    # MusicBrainz ids
    _s("recording_mbid"), _s("release_mbid"), _s("release_group_mbid"), _s("track_mbid"),
    _a("artist_mbids"), _a("artist_names"),
    # Last.fm and Spotify ids
    _s("lastfm_artist_mbid"), _s("lastfm_track_mbid"), _s("lastfm_release_mbid"),
    _s("spotify_id"), _a("spotify_artist_ids"),
    _s("isrc"),
])

TRACK_METADATA = StructType([
    _s("track_name"), _s("artist_name"), _s("release_name"),
    StructField("additional_info", ADDITIONAL_INFO),
])

LISTEN_SCHEMA = StructType([
    _l("user_id"), _s("user_name"), _l("timestamp"), _s("recording_msid"),
    StructField("track_metadata", TRACK_METADATA),
    _s("_corrupt"),  # Spark puts the raw line here when it cannot parse it
])