import dlt
from pyspark.sql.functions import col, lit, row_number, max
from pyspark.sql.window import Window

# ── ID Registry Table ──────────────────────────────────────────────────────────
@dlt.table(
    name="dim_news_sentiment_id_registry",
    table_properties={"quality": "gold"},
    comment="Surrogate key registry for sentiments"
)
def dim_news_sentiment_id_registry():
    CATALOG = spark.conf.get("project.catalog")
    try:
        existing = spark.read.table(f"{CATALOG}.gold.dim_news_sentiment_id_registry")
    except:
        existing = spark.createDataFrame([], "sentiment STRING, sentiment_id LONG")

    incoming = dlt.read("LIVE.news_silver").select("overall_sentiment_label").distinct()

    # new_sentiments = incoming.join(existing, on="sentiment", how="left_anti")
    new_sentiments = incoming.join(existing, on=col("sentiment") == col("overall_sentiment_label"), how="left_anti")


    max_id = existing.agg(max("sentiment_id")).collect()[0][0] or 0

    window = Window.orderBy("overall_sentiment_label")
    new_sentiments_with_id = new_sentiments.withColumn(
        "sentiment_id",
        row_number().over(window) + lit(max_id)
    )

    return existing.union(new_sentiments_with_id) 