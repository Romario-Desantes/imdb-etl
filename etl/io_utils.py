# E і L частини конвеєра: читання сирих TSV, проміжний шар Parquet,
# запис результатів
import os

from pyspark.sql import SparkSession
import pyspark.sql.functions as F

from etl.schemas import SCHEMAS

DATA_DIR = os.environ.get("IMDB_DATA", "imdb-data/")
STAGE_DIR = DATA_DIR + "parquet/"
RESULTS_DIR = os.environ.get("IMDB_RESULTS", "imdb-results/")


def get_spark():
    # local[*] - усі ядра; shuffle.partitions зменшив з 200, бо машина одна.
    # vectored IO у Parquet читає файл дуже великими шматками; з папки Windows,
    # змонтованої в Docker, це падало з "Cannot allocate memory" на завданні 4
    return (SparkSession.builder
            .master("local[*]")
            .appName("imdb-etl")
            .config("spark.sql.shuffle.partitions", "64")
            .config("spark.hadoop.parquet.hadoop.vectored.io.enabled", "false")
            .getOrCreate())


def read_data(spark, name):
    """Читає сирий TSV.gz з IMDB за схемою; '\\N' у файлах означає пропуск."""
    path = DATA_DIR + name + ".tsv.gz"
    # quote="" бо в назвах трапляються лапки, які не є обгорткою поля
    df = spark.read.csv(path, header=True, sep="\t", schema=SCHEMAS[name],
                        nullValue="\\N", quote="")
    # про всяк випадок, як у методичці: якщо '\N' лишився в текстових полях
    for c, t in df.dtypes:
        if t == "string":
            df = df.withColumn(c, F.when(F.col(c) == "\\N", None)
                               .otherwise(F.col(c)))
    return df


def stage(spark, name):
    """Один раз перекладає сирий файл у Parquet. gzip не ділиться на частини,
    тому з TSV.gz Spark читає в один потік, а з Parquet - паралельно."""
    out = STAGE_DIR + name
    if not os.path.exists(out + "/_SUCCESS"):
        read_data(spark, name).write.mode("overwrite").parquet(out)
    return spark.read.parquet(out)


def write_data(df, task_name, compress=False):
    """Записує результат у TSV у каталог imdb-results/<task_name>."""
    output_dir = RESULTS_DIR + task_name
    w = df.write.mode("overwrite").option("header", True).option("sep", "\t")
    if compress:  # для великих результатів (завдання 1 і 4)
        w = w.option("compression", "gzip")
    w.csv(output_dir)
    print(f"Запис результату у: {output_dir}")
