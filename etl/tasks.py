# T частина конвеєра: завдання 1-4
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


TASKS = {f"task{i}": globals()[f"task{i}"] for i in range(1, 5)}
OUTPUT = {
    "task1": "task1_ukrainian_titles",
    "task2": "task2_born_19th_century",
    "task3": "task3_long_movies",
    "task4": "task4_actors_characters",
}
