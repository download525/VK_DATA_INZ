import csv
import json
from itertools import combinations
from pathlib import Path

import pyarrow as pa
from pyspark.sql import SparkSession, functions as F

from pyspark.sql.types import ArrayType, StringType

from iceberg import BUCKET, RESULTS, RUN, bronze, catalog, export_versions, save_objects, save_silver, storage

GOLD = pa.schema([("size", pa.int32()), ("stack", pa.list_(pa.string())),
                  ("vacancies", pa.int64()), ("paid", pa.int64()), ("median_net", pa.float64())])


def clean(raw):
    title = F.lower("name")
    frame = raw.filter(title.contains("php") & title.rlike("разработчик|программист|developer"))
    skills = F.transform(F.split("key_skills", ","), lambda s: F.lower(F.trim(s)))
    skills = F.array_sort(F.array_distinct(F.filter(skills, lambda s: s != "")))
    frame = frame.select(
        F.col("id").cast("long").alias("id"), "name", "city",
        F.to_timestamp("published", "yyyy-MM-dd HH:mm:ss").alias("published"),
        skills.alias("skills"), F.col("salary_currency").alias("currency"),
        F.col("salary_from").cast("double").alias("lower"),
        F.col("salary_to").cast("double").alias("upper"),
    )
    lo, hi = F.col("lower"), F.col("upper")
    amount = (F.when((lo > 0) & (hi > 0), (lo + hi) / 2)
              .when(lo > 0, lo).when(hi > 0, hi))
    day = F.to_date("published")
    usd = (F.when(day == "2026-05-03", 74.8014)
           .when(day == "2026-06-03", 72.5597))
    rate = F.when(F.col("currency") == "RUR", 1.0).when(F.col("currency") == "USD", usd)
    frame = frame.withColumn("rate", rate).withColumn("gross_rub", F.round(amount * rate, 2))
    annual = F.col("gross_rub") * 12
    tax = annual * 0.13
    for limit, increment in [(2400000, 0.02), (5000000, 0.03), (20000000, 0.02), (50000000, 0.02)]:
        tax += F.greatest(annual - limit, F.lit(0)) * increment
    return frame.withColumn("net_rub", F.round((annual - tax) / 12, 2))


def quality(df):
    skills = F.col("skills")
    lo, hi = F.col("lower"), F.col("upper")
    checks = {
        # Без номера и названия нельзя проверить вариант и отличить вакансии друг от друга.
        "missing_id_title": F.col("id").isNull() | (F.length(F.trim("name")) == 0),
        # Неверная дата или будущая публикация исказит месячные разделы.
        "invalid_date": F.col("published").isNull() | (F.col("published") > F.current_timestamp()),
        # Ноль обозначает пропуск. Отрицательная или перевёрнутая вилка даёт ложную середину.
        "invalid_bounds": lo.isNull() | hi.isNull() | (lo < 0) | (hi < 0) | ((hi > 0) & (lo > hi)),
        # Неизвестный курс нельзя подменять единицей или терять зарплату при переводе.
        "missing_rate": ((lo > 0) | (hi > 0)) & F.col("rate").isNull(),
        # Проверяем масштаб месячных сумм, чтобы заметить тысячи вместо рублей или годовой оклад.
        "net_out_of_range": F.col("net_rub").isNotNull() & ~F.col("net_rub").between(10000, 2000000),
        # Пустые элементы и повторы увеличивают число сочетаний. Пустой список допустим.
        "dirty_skills": skills.isNull() | (F.size(skills) != F.size(F.array_distinct(skills))) |
                        F.exists(skills, lambda s: (s == "") | (s != F.lower(F.trim(s)))),
    }
    errors = df.agg(*(F.count(F.when(cond, 1)).alias(k) for k, cond in checks.items()),
                    # Повторный ID удваивает вклад одной вакансии в частоту.
                    (F.count("*") - F.countDistinct("id")).alias("duplicate_id")).first().asDict()
    print("quality", errors)
    if any(errors.values()):
        raise ValueError(errors)
    df.groupBy(F.date_format("published", "yyyy-MM").alias("month")).agg(
        F.count("*").alias("jobs"), F.count("net_rub").alias("paid"),
        F.sum((F.size("skills") > 0).cast("int")).alias("skilled")).orderBy("month").show()
    df.filter("currency = 'USD'").select("id", "published", "rate", "gross_rub", "net_rub").show()


@F.udf(ArrayType(ArrayType(StringType())))
def stacks(skills):
    return [list(s) for length in (1, 2, 3) for s in combinations(skills, length)]


def gold(df, threshold):
    exploded = df.select(F.explode(stacks("skills")).alias("stack"), "net_rub")
    grouped = exploded.groupBy("stack").agg(F.count("*").alias("vacancies"),
                                          F.count("net_rub").alias("paid"),
                                          F.median("net_rub").alias("median"))
    result = grouped.select(F.size("stack").alias("size"), "stack", "vacancies", "paid",
                            F.when(F.col("paid") >= threshold, F.round("median", 2)).alias("median_net"))
    return pa.Table.from_pylist([r.asDict() for r in result.collect()], schema=GOLD)


def compare(old, new):
    index = {tuple(r["stack"]): r for r in old}
    assert len(index) == len(new)
    changes = []
    for row in new:
        before = index[tuple(row["stack"])]
        assert (before["vacancies"], before["paid"]) == (row["vacancies"], row["paid"])
        assert (before["median_net"] is not None) == (row["paid"] >= 30)
        assert (row["median_net"] is not None) == (row["paid"] >= 10)
        if before["median_net"] != row["median_net"]:
            changes.append(row)
    for k in (1, 2, 3):
        data = [r for r in old if r["size"] == k]
        ranked = sorted(data, key=lambda r: (-r["vacancies"], r["stack"]))
        ref = json.loads(Path(f"/hw3/skills{k}.json").read_bytes())
        assert [[r["stack"], r["vacancies"]] for r in ranked] == ref
        print(f"size={k} keys={len(data)} total={sum(r['vacancies'] for r in data)} top10=10/10")
        with (RESULTS / f"top{k}.csv").open("w", newline="", encoding="utf-8") as file:
            out = csv.writer(file)
            out.writerow(["stack", "hw3_count", "gold_count", "paid", "hw3_tag_median", "current_median"])
            for row, (_, count) in zip(ranked[:10], ref):
                current = next(r for r in new if r["stack"] == row["stack"])
                out.writerow([" + ".join(row["stack"]), count, row["vacancies"], row["paid"],
                              row["median_net"], current["median_net"]])
    with (RESULTS / "changes.csv").open("w", newline="", encoding="utf-8") as file:
        out = csv.writer(file)
        out.writerow(["size", "stack", "vacancies", "paid", "before", "after"])
        for r in sorted(changes, key=lambda r: (r["size"], -r["paid"], r["stack"])):
            out.writerow([r["size"], " + ".join(r["stack"]), r["vacancies"], r["paid"],
                          index[tuple(r["stack"])]["median_net"], r["median_net"]])


def main(spark):
    RESULTS.mkdir(exist_ok=True)
    s3 = storage()
    if BUCKET not in {b["Name"] for b in s3.list_buckets()["Buckets"]}:
        s3.create_bucket(Bucket=BUCKET)
    cat = catalog()
    cat.create_namespace(RUN)
    print("namespace", RUN, "spark", spark.version)
    table = bronze(cat)
    fields = ("id", "name", "city", "published", "key_skills", "salary_currency", "salary_from", "salary_to")
    raw = spark.createDataFrame(table.scan(selected_fields=fields).to_arrow().to_pylist())
    silver = clean(raw).cache()
    quality(silver)
    saved = save_silver(cat, silver)
    data = spark.createDataFrame(saved.scan().to_arrow().to_pylist()).repartition(4).cache()
    view = cat.create_table(f"{RUN}.gold", schema=GOLD)
    view.append(gold(data, 30))
    compare_rows = view.scan().to_arrow().to_pylist()
    updated = gold(data, 10)
    compare(compare_rows, updated.to_pylist())
    view.manage_snapshots().create_tag(view.current_snapshot().snapshot_id, "hw3").commit()
    view.overwrite(updated)
    old, new = export_versions(catalog().load_table(f"{RUN}.gold"))
    compare(old, new)
    save_objects(s3)


if __name__ == "__main__":
    spark = (SparkSession.builder.appName("php-iceberg").config("spark.ui.enabled", "false")
             .config("spark.sql.shuffle.partitions", "4").config("spark.sql.session.timeZone", "UTC")
             .getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    try:
        main(spark)
    finally:
        spark.stop()
