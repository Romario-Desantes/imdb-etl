# Візуалізація результатів ETL (запускаю на звичайному Python, без Spark):
# результати невеликі, тому їх достатньо прочитати pandas.
# Результат завдання 4 (43 млн рядків) тут не малюю, він занадто великий.
import glob
import os

import matplotlib.pyplot as plt
import pandas as pd

RESULTS = "imdb-results/"
OUT = "figures/"
BLUE = "#257de0"
os.makedirs(OUT, exist_ok=True)
plt.rcParams["font.size"] = 11


def load(task):
    """Склеює всі part-файли одного результату (Spark пише їх кілька)."""
    parts = sorted(glob.glob(RESULTS + task + "/part-*.csv*"))
    frames = [pd.read_csv(p, sep="\t", escapechar="\\") for p in parts]
    return pd.concat(frames, ignore_index=True)


def barh(ax, labels, values, fmt="{:,.0f}"):
    """Горизонтальні стовпці з підписом значення в кінці кожного."""
    ax.barh(labels, values, color=BLUE, height=0.7)
    ax.invert_yaxis()  # найбільше значення зверху
    for y, v in enumerate(values):
        ax.text(v, y, " " + fmt.format(v).replace(",", " "), va="center",
                fontsize=9)
    ax.spines[["top", "right"]].set_visible(False)
    ax.grid(axis="x", alpha=0.3)


def short(text, n):
    """Обрізає довгу назву і ставить три крапки в кінці."""
    return text if len(text) <= n else text[:n - 1].rstrip() + "…"


def save(fig, name):
    fig.tight_layout()
    fig.savefig(OUT + name, dpi=150)
    plt.close(fig)
    print("збережено", OUT + name)


# Завдання 1: тип назв, доступних українською
t1 = load("task1_ukrainian_titles")
types = t1["types"].fillna("не вказано").value_counts()
fig, ax = plt.subplots(figsize=(8, 3))
barh(ax, types.index, types.values)
n = f"{len(t1):,}".replace(",", " ")  # 37 748 замість 37,748
ax.set(title=f"Завдання 1: {n} назв для регіону UA за типом",
       xlabel="кількість назв")
save(fig, "task1_types.png")

# Завдання 2: скільки людей народилось у кожному десятилітті XIX століття
t2 = load("task2_born_19th_century")
dec = ((t2["birthYear"] - 1) // 10 * 10 + 1).value_counts().sort_index()
fig, ax = plt.subplots(figsize=(9, 4))
ax.bar([f"{d}-{d + 9}" for d in dec.index], dec.values, color=BLUE)
ax.set(title="Завдання 2: люди з IMDB, народжені у XIX столітті",
       xlabel="роки народження", ylabel="осіб")
ax.tick_params(axis="x", rotation=45)
ax.grid(axis="y", alpha=0.3)
save(fig, "task2_births.png")

# Завдання 3: тривалість фільмів довших за 2 години і роки виходу
t3 = load("task3_long_movies")
fig, (a1, a2) = plt.subplots(1, 2, figsize=(12, 4))
a1.hist(t3["duration_in_minutes"].clip(upper=300), bins=36, color=BLUE)
a1.set(title="Тривалість (усе понад 300 хв - в останньому стовпці)",
       xlabel="хвилин", ylabel="фільмів")
by_dec = (t3["startYear"].dropna() // 10 * 10).astype(int).value_counts()
by_dec = by_dec.sort_index()
a2.bar(by_dec.index.astype(str), by_dec.values, color=BLUE)
a2.set(title="Фільми понад 2 години за десятиліттями", xlabel="десятиліття",
       ylabel="фільмів")
a2.tick_params(axis="x", rotation=45)
for a in (a1, a2):
    a.grid(axis="y", alpha=0.3)
save(fig, "task3_long_movies.png")

# Завдання 5: топ-15 регіонів за кількістю "дорослих" назв
t5 = load("task5_adult_by_region").head(15)
fig, ax = plt.subplots(figsize=(8, 5))
barh(ax, t5["region"], t5["adult_titles"])
ax.set(title="Завдання 5: топ-15 регіонів за кількістю adult-назв",
       xlabel="назв")
save(fig, "task5_adult_regions.png")

# Завдання 6: топ-15 серіалів за кількістю епізодів
t6 = load("task6_top50_series").head(15)
fig, ax = plt.subplots(figsize=(9, 5.5))
barh(ax, [short(t, 40) for t in t6["title"]], t6["episodes"])
ax.set(title="Завдання 6: топ-15 серіалів за кількістю епізодів",
       xlabel="епізодів")
save(fig, "task6_series.png")

# Завдання 7: найкращий фільм кожного десятиліття
t7 = load("task7_top10_by_decade")
best = t7[t7["rank_in_decade"] == 1]
labels = [f"{d}-ті: {short(t, 36)}"
          for d, t in zip(best["decade"], best["title"])]
fig, ax = plt.subplots(figsize=(9, 6))
barh(ax, labels, best["averageRating"], fmt="{:.1f}")
ax.set(title="Завдання 7: фільм № 1 кожного десятиліття",
       xlabel="середній рейтинг IMDB (фільми від 10 000 голосів)",
       xlim=(0, 10.5))
save(fig, "task7_decades.png")

# Завдання 8: найкращий фільм у кожному жанрі
t8 = load("task8_top10_by_genre")
best = t8[t8["rank_in_genre"] == 1]
labels = [f"{g}: {short(t, 34)}"
          for g, t in zip(best["genre"], best["title"])]
fig, ax = plt.subplots(figsize=(9, 8))
barh(ax, labels, best["averageRating"], fmt="{:.1f}")
ax.set(title="Завдання 8: фільм № 1 у кожному жанрі",
       xlabel="середній рейтинг IMDB (фільми від 10 000 голосів)",
       xlim=(0, 10.5))
save(fig, "task8_genres.png")
