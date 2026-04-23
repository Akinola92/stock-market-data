import dlt
from pyspark.sql.functions import col, from_json
from pyspark.sql.types import ArrayType, StructType, StructField, StringType
#from tests.conftest import spark

# ── Staging View ───────────────────────────────────────────────────────────────
@dlt.view(comment="Staging view exploding the topic column")
def stg_fact_news():

    schema = ArrayType(StructType([
        StructField("relevance_score", StringType()),
        StructField("topic", StringType())
    ]))

    #df_parsed = spark.readStream.table("LIVE.news_silver").withColumn("topics_parsed", from_json(col("topics"), schema))

    df = (spark.readStream
        .option("skipChangeCommits", "true")
        .table("LIVE.news_silver")
        .select(
        col("overall_sentiment_label"),
        col("url"),
        col("time_published"),
        col("source"), 
        col("ticker"), 
        col("topics")[0]["topic"].alias("topic_1"),
        col("topics")[1]["topic"].alias("topic_2"),
        col("topics")[2]["topic"].alias("topic_3"),
        col("topics")[3]["topic"].alias("topic_4"),
        col("topics")[4]["topic"].alias("topic_5"),
        ).distinct()
    )
    return df



@dlt.table(
    name="fact_news",
    comment="Fact table containing news records with foreign keys",
    table_properties={"quality": "gold"}
)
def fact_news():
    # Read from upstream silver DLT table
    incoming = (spark.readStream
                .option("skipChangeCommits", "true")
                .table("LIVE.stg_fact_news")
                )
    # Read dim tables for key lookups
    dim_topic = dlt.read("LIVE.dim_topic")
    dim_article = dlt.read("LIVE.dim_article")
    dim_source = dlt.read("LIVE.dim_news_source_id_registry")
    dim_ticker = dlt.read("LIVE.dim_news_ticker_id_registry")
    dim_sentiment = dlt.read("LIVE.dim_news_sentiment_id_registry")
    CATALOG = spark.conf.get("project.catalog")
    dim_datetime = dlt.read(f"{CATALOG}.gold.dim_datetime")

    # Alias each copy of dim_topic separately
    dim_topic_1 = dim_topic.alias("dim_topic_1")
    dim_topic_2 = dim_topic.alias("dim_topic_2")
    dim_topic_3 = dim_topic.alias("dim_topic_3")
    dim_topic_4 = dim_topic.alias("dim_topic_4")
    dim_topic_5 = dim_topic.alias("dim_topic_5")

    return (
        incoming
        .join(dim_topic_1, on=col("topic_1") == col("dim_topic_1.topic"), how="left")
        .join(dim_topic_2, on=col("topic_2") == col("dim_topic_2.topic"), how="left")
        .join(dim_topic_3, on=col("topic_3") == col("dim_topic_3.topic"), how="left")
        .join(dim_topic_4, on=col("topic_4") == col("dim_topic_4.topic"), how="left")
        .join(dim_topic_5, on=col("topic_5") == col("dim_topic_5.topic"), how="left")
        .join(dim_article,   on="url",   how="left")
        .join(dim_source,    on="source",    how="left")
        .join(dim_ticker,    on="ticker",    how="left")
        .join(dim_sentiment, on=col("sentiment") == col("overall_sentiment_label"), how="left")
        .select(
            col("sentiment_id"),
            col("dim_topic_1.topic_id").alias("topic_1_id"),
            col("dim_topic_2.topic_id").alias("topic_2_id"),
            col("dim_topic_3.topic_id").alias("topic_3_id"),
            col("dim_topic_4.topic_id").alias("topic_4_id"),
            col("dim_topic_5.topic_id").alias("topic_5_id"),
            col("source_id"),
            col("article_id"),
            col("ticker_id"),
            col("stg_fact_news.time_published").alias("time_published"),
            col("overall_sentiment_score")
        )
    )