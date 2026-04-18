import dlt
from pyspark.sql.functions import col, lit, row_number, max , explode
from pyspark.sql.window import Window

# ── Staging View ───────────────────────────────────────────────────────────────
@dlt.view(comment="Staging view for topic dimension")
def stg_dim_topic():
    # registry = dlt.read("dim_news_topic_id_registry")

    return (
        spark.readStream.table("LIVE.news_silver").select(explode(col("topics")).alias("topic_struct"))       
        .select(col("topic_struct.topic").alias("topic")) # Extract just the topic string from the struct    
        .distinct() # Deduplicate
        # .join(registry, on="topic", how="left")
    )




# ── ID Registry Table ──────────────────────────────────────────────────────────
@dlt.table(
    name="dim_news_topic_id_registry",
    table_properties={"quality": "gold"},
    comment="Surrogate key registry for topics"
)
def dim_news_topic_id_registry():
    try:
        existing = spark.read.table("prices_project.gold.dim_news_topic_id_registry")
    except:
        existing = spark.createDataFrame([], "topic STRING, topic_id LONG")

    incoming = spark.readStream.table("LIVE.stg_dim_topic").select("topic").distinct()

    new_topics = incoming.join(existing, on="topic", how="left_anti")

    max_id = existing.agg(max("topic_id")).collect()[0][0] or 0

    window = Window.orderBy("topic")
    new_topics_with_id = new_topics.withColumn(
        "topic_id",
        row_number().over(window) + lit(max_id)
    )

    return existing.union(new_topics_with_id)

@dlt.table(
    table_properties = {"quality": "gold"}, 
    comment = "Silver News Table",
    name = "dim_topic"
)
def dim_topic():

    registry = dlt.read("dim_news_topic_id_registry")

    df = spark.readStream.table("LIVE.stg_dim_topic").join(registry, on="topic", how="left")
    return df

"""

dim_topic = (
    df
    # Explode the array so each topic object becomes its own row
    .select(explode(col("topics")).alias("topic_struct"))
    # Extract just the topic string from the struct
    .select(col("topic_struct.topic").alias("topic_name"))
    # Deduplicate
    .distinct()
    # Add a surrogate key
    .withColumn("topic_id", monotonically_increasing_id())
    .select("topic_id", "topic_name")
)
"""


