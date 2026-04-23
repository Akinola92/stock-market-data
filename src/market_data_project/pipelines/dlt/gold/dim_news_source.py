import dlt
from pyspark.sql.functions import col, lit, row_number, max
from pyspark.sql.window import Window

# ── ID Registry Table ──────────────────────────────────────────────────────────
@dlt.table(
    name="dim_news_source_id_registry",
    table_properties={"quality": "gold"},
    comment="Surrogate key registry for sources"
)
def dim_news_source_id_registry():
    CATALOG = spark.conf.get("project.catalog")
    try:
        existing = spark.read.table(f"{CATALOG}.gold.dim_news_source_id_registry")
    except:
        existing = spark.createDataFrame([], "source STRING, source_id LONG")

    incoming = dlt.read("LIVE.news_silver").select("source").distinct()

    new_sources = incoming.join(existing, on="source", how="left_anti")

    max_id = existing.agg(max("source_id")).collect()[0][0] or 0

    window = Window.orderBy("source")
    new_sources_with_id = new_sources.withColumn(
        "source_id",
        row_number().over(window) + lit(max_id)
    )

    return existing.union(new_sources_with_id) 