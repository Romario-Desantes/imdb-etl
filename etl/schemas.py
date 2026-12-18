# Схеми для файлів IMDB
# опис полів: https://developer.imdb.com/non-commercial-datasets/
# Схему задаю явно: inferSchema на гігабайтних файлах читав би їх двічі
import pyspark.sql.types as T

S, I, D = T.StringType(), T.IntegerType(), T.DoubleType()


def schema(*fields):
    return T.StructType([T.StructField(name, typ, True) for name, typ in fields])


SCHEMAS = {
    "title.akas": schema(("titleId", S), ("ordering", I), ("title", S),
                         ("region", S), ("language", S), ("types", S),
                         ("attributes", S), ("isOriginalTitle", I)),
    "title.basics": schema(("tconst", S), ("titleType", S), ("primaryTitle", S),
                           ("originalTitle", S), ("isAdult", I), ("startYear", I),
                           ("endYear", I), ("runtimeMinutes", I), ("genres", S)),
    "title.crew": schema(("tconst", S), ("directors", S), ("writers", S)),
    "title.episode": schema(("tconst", S), ("parentTconst", S),
                            ("seasonNumber", I), ("episodeNumber", I)),
    "title.principals": schema(("tconst", S), ("ordering", I), ("nconst", S),
                               ("category", S), ("job", S), ("characters", S)),
    "title.ratings": schema(("tconst", S), ("averageRating", D), ("numVotes", I)),
    "name.basics": schema(("nconst", S), ("primaryName", S), ("birthYear", I),
                          ("deathYear", I), ("primaryProfession", S),
                          ("knownForTitles", S)),
}
