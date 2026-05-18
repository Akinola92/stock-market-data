import dlt
from pyspark.sql.functions import col, lit, row_number, max, explode
from pyspark.sql.window import Window

# ── ID Registry ────────────────────────────────────────────────────────────────
"""
@dlt.table(
    name="dim_article_id_registry",
    table_properties={"quality": "gold"},
    comment="Surrogate key registry for articles"
)
def dim_article_id_registry():
    CATALOG = spark.conf.get("project.catalog")

    try:
        existing = spark.read.table(f"{CATALOG}.gold.dim_article_id_registry")
    except:
        existing = spark.createDataFrame([], "url STRING, article_id LONG")

    incoming = dlt.read("news_silver").select("url").distinct()

    new_articles = incoming.join(existing, on="url", how="left_anti")

    max_id = existing.agg(max("article_id")).collect()[0][0] or 0

    window = Window.orderBy("url")
    new_articles_with_id = new_articles.withColumn(
        "article_id",
        row_number().over(window) + lit(max_id)
    )

    return existing.union(new_articles_with_id)
"""

from pyspark.sql.functions import col, sha2, conv, abs

@dlt.table(
    name="dim_article_id_registry",
    table_properties={"quality": "gold"},
    comment="Surrogate key registry for articles"
)
def dim_article_id_registry():
    return (
        dlt.read("news_silver")
        .select("url")
        .distinct()
        .withColumn(
            "article_id",
            conv(sha2(col("url"), 256).substr(1, 15), 16, 10).cast("long")  # deterministic hash of URL
        )
    )

# ── Staging View ───────────────────────────────────────────────────────────────
@dlt.view(comment="Staging view for article dimension")
def stg_dim_article():
    registry = dlt.read("dim_article_id_registry")

    return (
        spark.readStream.option("skipChangeCommits", "true")
        .table("LIVE.news_silver")
        .select(
            col("url"),
            col("title"),
            col("summary"),
            col("authors"),          # This is an array — see note below
            col("overall_sentiment_score"),
            col("time_published")    # Used for sequence_by
        )
        .dropDuplicates(["url"])
        .join(registry, on="url", how="left")
    )


# ── Dim Article Table with SCD Type 2 ─────────────────────────────────────────
"""
@dlt.table(
    name="dim_article",
    table_properties={"quality": "gold"},
    comment="Article dimension table with SCD Type 2"
)
def dim_article():
    pass
"""

dlt.create_streaming_table(name="dim_article")

dlt.create_auto_cdc_flow(
    target="dim_article",
    source="stg_dim_article",
    keys=["url"],                           # Natural key
    sequence_by=col("time_published"),      # Orders changes chronologically
    stored_as_scd_type=2,
    track_history_column_list=[
        "title",
        "summary",
        "authors",
        "overall_sentiment_score"
    ]
)