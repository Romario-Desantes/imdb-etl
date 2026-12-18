# imdb-etl

ETL-конвеєр на Apache Spark (PySpark) для відкритих даних IMDB.
Лабораторна робота № 4 з дисципліни «Методи та засоби інженерії даних та знань», варіант 17.

## Що робить конвеєр

- **Extract** - читає сирі файли `*.tsv.gz` з явною схемою (`etl/schemas.py`), `\N` у файлах означає пропуск.
- **Staging** - один раз перекладає кожен файл у Parquet (`imdb-data/parquet/`). gzip не ділиться на частини, тому з `tsv.gz` Spark читає в один потік, а з Parquet паралельно на всіх ядрах.
- **Transform** - завдання 1-8 у `etl/tasks.py` (DataFrame API Spark SQL, join, groupBy, віконні функції).
- **Load** - кожен результат записується в TSV з заголовком у `imdb-results/<завдання>/`, великі результати (завдання 1 і 4) стиснуті gzip.

## Структура

```
imdb-etl/
├── main.py            точка входу: test | stage | task1 ... task8 | all
├── etl/
│   ├── schemas.py     схеми 7 файлів IMDB
│   ├── io_utils.py    SparkSession, читання, staging у Parquet, запис
│   └── tasks.py       завдання 1-8
├── conf/
│   └── log4j2.properties   менше службових повідомлень Spark
├── run.cmd            запуск у Docker-контейнері зі Spark
├── visualize.py       графіки за результатами (pandas + matplotlib)
├── figures/           збережені графіки
├── imdb-data/         файли IMDB (не в репозиторії)
└── imdb-results/      результати (не в репозиторії)
```

## Дані

7 файлів з офіційного джерела IMDB (https://developer.imdb.com/non-commercial-datasets/,
завантаження з https://datasets.imdbws.com/) кладу в `imdb-data/`:
`name.basics`, `title.akas`, `title.basics`, `title.crew`, `title.episode`, `title.principals`, `title.ratings` (усі `.tsv.gz`, разом близько 2 ГБ).

| Файл | Рядків |
|---|---:|
| title.akas | 61 084 735 |
| title.basics | 13 080 084 |
| title.crew | 13 080 084 |
| title.episode | 10 133 155 |
| title.principals | 103 485 584 |
| title.ratings | 1 744 465 |
| name.basics | 15 906 301 |

## Запуск

Spark запускаю в Docker з офіційного образу `spark:python3` (Spark 4.3.0, Java 21), тому локально ставити Java і Spark не треба:

```
run.cmd test             перевірка: маленький DataFrame і версія Spark
run.cmd stage            один раз: tsv.gz -> Parquet (близько 18 хв)
run.cmd task1 task2      окремі завдання
run.cmd all              усі 8 завдань
python visualize.py      графіки в figures/
```

`run.cmd` монтує теку проєкту в контейнер і викликає `spark-submit --driver-memory 4g main.py ...`.
Без Docker можна так: `pip install pyspark`, потім `spark-submit main.py all`.

## Завдання і результати

Час - на комп'ютері з 8 ядрами, Spark `local[*]`, після staging у Parquet.

| № | Завдання | Рядків у результаті | Час, с |
|---|---|---:|---:|
| 1 | Назви, доступні українською (регіон UA) | 37 748 | 24 |
| 2 | Люди, народжені у 1801-1900 роках | 44 344 | 14 |
| 3 | Фільми (titleType = movie) довші за 2 години | 46 280 | 64 |
| 4 | Актори/актриси, назви і персонажі | 42 963 453 | 241 |
| 5 | Кількість adult-назв за регіонами, топ-100 | 100 | 56 |
| 6 | Кількість епізодів у серіалах, топ-50 | 50 | 48 |
| 7 | Топ-10 фільмів кожного десятиліття | 113 | 57 |
| 8 | Топ-10 фільмів у кожному жанрі | 224 | 38 |

Рішення, які я прийняв:

- для назв беру оригінальну назву (`isOriginalTitle = 1`), по одній на `titleId`;
- у завданні 3 беру тільки `titleType = movie`, бо в серіалів `runtimeMinutes` - це тривалість серії;
- у завданні 6 рахую кількість рядків епізодів, а не `max(episodeNumber)`, бо нумерація починається заново в кожному сезоні;
- у завданнях 7 і 8 враховую фільми від 10 000 голосів, інакше в топ потрапляють фільми з рейтингом 10 і кількома голосами.

## Git

Гілки: `main` (стабільна), `develop` (інтеграція), `feature/*` для кожної частини роботи і `fix/*` для виправлень.
Кожна така гілка зливається в `develop` командою `git merge --no-ff`, щоб в історії було видно кожну частину роботи, потім `develop` зливається в `main`.
