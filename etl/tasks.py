# T частина конвеєра: завдання 1-8
from pyspark.sql import Window
import pyspark.sql.functions as F

from etl.io_utils import stage


def original_titles(spark):
    # одна назва на кожен titleId - оригінальна (isOriginalTitle = 1)
    return (stage(spark, "title.akas")
            .where(F.col("isOriginalTitle") == 1)
            .select("titleId", "title")
            .dropDuplicates(["titleId"]))


def task1(spark):
    """Назви, доступні українською (регіон UA)."""
    return (stage(spark, "title.akas")
            .where(F.col("region") == "UA")
            .select("titleId", F.col("title").alias("title_in_Ukrainian"),
                    "language", "types"))


def task2(spark):
    """Люди, народжені у XIX столітті (1801-1900)."""
    return (stage(spark, "name.basics")
            .where(F.col("birthYear").between(1801, 1900))
            .select("nconst", "primaryName", "birthYear", "deathYear")
            .orderBy("birthYear", "primaryName"))


def task3(spark):
    """Фільми довші за 2 години. Беру тільки titleType = movie,
    інакше потрапляють серіали, у яких runtime - це тривалість серії."""
    long_movies = (stage(spark, "title.basics")
                   .where((F.col("titleType") == "movie")
                          & (F.col("runtimeMinutes") > 120))
                   .select("tconst", "startYear", "runtimeMinutes"))
    return (long_movies
            .join(original_titles(spark),
                  long_movies["tconst"] == F.col("titleId"), "inner")
            .select(F.col("title").alias("title_original"), "startYear",
                    F.col("runtimeMinutes").alias("duration_in_minutes"))
            .orderBy(F.col("duration_in_minutes").desc()))


def task4(spark):
    """Актори/актриси, назви фільмів і персонажі."""
    principals = (stage(spark, "title.principals")
                  .where(F.col("category").isin("actor", "actress")))
    names = stage(spark, "name.basics").select("nconst", "primaryName")
    # characters зберігається як JSON-масив рядком: ["Self","Host"] -> Self, Host
    chars = F.regexp_replace("characters", r'^\[|\]$', "")
    chars = F.regexp_replace(F.regexp_replace(chars, r'","', ", "), '"', "")
    return (principals
            .join(names, "nconst", "inner")
            .join(original_titles(spark),
                  principals["tconst"] == F.col("titleId"), "inner")
            .select("primaryName", "category", "title",
                    chars.alias("characters")))


def task5(spark):
    """Кількість "дорослих" назв за регіонами, топ-100."""
    adult = (stage(spark, "title.basics")
             .where(F.col("isAdult") == 1)
             .select("tconst"))
    akas = stage(spark, "title.akas").where(F.col("region").isNotNull())
    return (adult
            .join(akas, adult["tconst"] == akas["titleId"], "inner")
            .groupBy("region")
            .agg(F.countDistinct("tconst").alias("adult_titles"))
            .orderBy(F.col("adult_titles").desc())
            .limit(100))


def task6(spark):
    """Кількість епізодів у серіалах, топ-50.
    max(episodeNumber) тут не підходить: нумерація починається заново
    в кожному сезоні, тому рахую кількість рядків епізодів у вікні серіалу."""
    w_count = Window.partitionBy("parentTconst")
    w_rank = (Window.partitionBy("parentTconst")
              .orderBy(F.col("seasonNumber").desc_nulls_last(),
                       F.col("episodeNumber").desc_nulls_last()))
    per_series = (stage(spark, "title.episode")
                  .withColumn("episodes", F.count("*").over(w_count))
                  .withColumn("seasons", F.max("seasonNumber").over(w_count))
                  .withColumn("rn", F.row_number().over(w_rank))
                  .where(F.col("rn") == 1)
                  .select("parentTconst", "episodes", "seasons"))
    return (per_series
            .join(original_titles(spark),
                  per_series["parentTconst"] == F.col("titleId"), "inner")
            .select("title", "episodes", "seasons")
            .orderBy(F.col("episodes").desc())
            .limit(50))


# без порогу в топ потрапляють фільми з рейтингом 10 і п'ятьма голосами
MIN_VOTES = 10000


def rated_movies(spark):
    ratings = (stage(spark, "title.ratings")
               .where(F.col("numVotes") >= MIN_VOTES))
    basics = (stage(spark, "title.basics")
              .where((F.col("titleType") == "movie") & (F.col("isAdult") == 0)))
    return (basics
            .join(ratings, "tconst", "inner")
            .join(original_titles(spark),
                  basics["tconst"] == F.col("titleId"), "inner")
            .select("title", "startYear", "genres", "averageRating",
                    "numVotes"))


def task7(spark):
    """Топ-10 фільмів за кожне десятиліття."""
    decade = (F.floor(F.col("startYear") / 10) * 10).cast("int")
    w = (Window.partitionBy("decade")
         .orderBy(F.col("averageRating").desc(), F.col("numVotes").desc()))
    return (rated_movies(spark)
            .withColumn("decade", decade)
            .where(F.col("decade").isNotNull())
            .withColumn("rank_in_decade", F.row_number().over(w))
            .where(F.col("rank_in_decade") <= 10)
            .select("decade", "rank_in_decade", "title", "averageRating",
                    "numVotes")
            .orderBy("decade", "rank_in_decade"))


def task8(spark):
    """Топ-10 фільмів у кожному жанрі (жанрів у фільму може бути до трьох)."""
    w = (Window.partitionBy("genre")
         .orderBy(F.col("averageRating").desc(), F.col("numVotes").desc()))
    return (rated_movies(spark)
            .withColumn("genre", F.explode(F.split("genres", ",")))
            .where(F.col("genre").isNotNull())
            .withColumn("rank_in_genre", F.row_number().over(w))
            .where(F.col("rank_in_genre") <= 10)
            .select("genre", "rank_in_genre", "title", "averageRating",
                    "numVotes")
            .orderBy("genre", "rank_in_genre"))


TASKS = {f"task{i}": globals()[f"task{i}"] for i in range(1, 9)}
OUTPUT = {
    "task1": "task1_ukrainian_titles",
    "task2": "task2_born_19th_century",
    "task3": "task3_long_movies",
    "task4": "task4_actors_characters",
    "task5": "task5_adult_by_region",
    "task6": "task6_top50_series",
    "task7": "task7_top10_by_decade",
    "task8": "task8_top10_by_genre",
}
