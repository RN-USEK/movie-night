"""Collection validators and the indexes that serve later operational queries.

MongoDB's bsonType "int" is a 32-bit integer. Movie and user ids in this
release fit that range, and Spark should read them as IntegerType.
"""

MOVIE_SCHEMA = {
    "bsonType": "object",
    "required": [
        "_id",
        "title",
        "titleSort",
        "releaseYear",
        "releaseDecade",
        "genres",
        "topTags",
    ],
    "additionalProperties": False,
    "properties": {
        "_id": {"bsonType": "int", "minimum": 1},
        "title": {"bsonType": "string", "minLength": 1},
        "titleSort": {"bsonType": "string", "minLength": 1},
        "releaseYear": {"bsonType": ["int", "null"]},
        "releaseDecade": {"bsonType": ["int", "null"]},
        "genres": {
            "bsonType": "array",
            "uniqueItems": True,
            "items": {"bsonType": "string", "minLength": 1},
        },
        "topTags": {
            "bsonType": "array",
            "maxItems": 5,
            "items": {
                "bsonType": "object",
                "required": ["tag", "applications"],
                "additionalProperties": False,
                "properties": {
                    "tag": {"bsonType": "string", "minLength": 1},
                    "applications": {"bsonType": "int", "minimum": 0},
                },
            },
        },
    },
}

USER_PROFILE_SCHEMA = {
    "bsonType": "object",
    "required": ["_id", "sampleRank"],
    "additionalProperties": False,
    "properties": {
        "_id": {"bsonType": "int", "minimum": 1},
        "sampleRank": {"bsonType": "int", "minimum": 1},
    },
}

WATCHLIST_SCHEMA = {
    "bsonType": "object",
    "required": ["_id", "userId", "movieId", "addedAt", "source"],
    "additionalProperties": False,
    "properties": {
        "_id": {"bsonType": "string", "minLength": 1},
        "userId": {"bsonType": "int", "minimum": 1},
        "movieId": {"bsonType": "int", "minimum": 1},
        "addedAt": {"bsonType": "date"},
        "source": {"bsonType": "string", "minLength": 1},
    },
}

# Keys follow the phase-2 access paths. The index study still starts from a
# copy that has only the mandatory _id index; these are the serving indexes.
MOVIE_INDEXES = [
    (
        [("releaseDecade", 1), ("titleSort", 1), ("_id", 1), ("releaseYear", 1)],
        "serving_decade_title",
    ),
    ([("titleSort", 1), ("_id", 1)], "serving_title_prefix"),
    ([("topTags.tag", 1)], "serving_tag"),
]

WATCHLIST_INDEXES = [
    ([("userId", 1), ("addedAt", -1), ("_id", 1)], "serving_user_recent"),
]

COLLECTIONS = {
    "movies": {"schema": MOVIE_SCHEMA, "indexes": MOVIE_INDEXES},
    "user_profiles": {"schema": USER_PROFILE_SCHEMA, "indexes": []},
    "watchlist": {"schema": WATCHLIST_SCHEMA, "indexes": WATCHLIST_INDEXES},
}
