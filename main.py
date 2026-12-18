# Точка входу ETL-конвеєра IMDB
# приклади: spark-submit main.py stage | test | task1 task2 | all
import sys
import time

from etl.io_utils import RESULTS_DIR, get_spark, stage, write_data
from etl.schemas import SCHEMAS
from etl.tasks import TASKS, OUTPUT

BIG = {"task1", "task4"}  # великі результати пишу стиснутими


def run_test(spark):
    # перевірка, що Spark працює: маленький DataFrame з 3 рядків
    df = spark.createDataFrame([("tt0108778", "Friends", 1994, 236),
                                ("tt0386676", "The Office", 2005, 188),
                                ("tt0903747", "Breaking Bad", 2008, 62)],
                               ["tconst", "title", "startYear", "episodes"])
    df.printSchema()
    df.show()
    print("Spark", spark.version, "| ядер:",
          spark.sparkContext.defaultParallelism)


def run_stage(spark):
    for name in SCHEMAS:
        t = time.time()
        df = stage(spark, name)
        n, sec = df.count(), time.time() - t
        print(f"{name:17} -> parquet: {n:>11,} рядків, {sec:6.1f} c")


def run_task(spark, name):
    t = time.time()
    df = TASKS[name](spark)
    print(f"\n=== {name}: {TASKS[name].__doc__.splitlines()[0]}")
    df.show(10, truncate=45)
    write_data(df, OUTPUT[name], compress=name in BIG)
    # читаю записаний результат назад, щоб перевірити запис
    n = (spark.read.option("header", True).option("sep", "\t")
         .csv(RESULTS_DIR + OUTPUT[name]).count())
    print(f"Рядків у результаті: {n:,} | час: {time.time() - t:.1f} c")


if __name__ == "__main__":
    args = sys.argv[1:] or ["test"]
    spark = get_spark()
    spark.sparkContext.setLogLevel("ERROR")
    if args == ["all"]:
        args = list(TASKS)
    for a in args:
        if a == "test":
            run_test(spark)
        elif a == "stage":
            run_stage(spark)
        else:
            run_task(spark, a)
    spark.stop()
