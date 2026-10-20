

from pyspark.sql.functions import sum, countDistinct

gold_category = (
    saved_silver
    .groupby("category_name")
    .agg(
        countDistinct("video_id").alias("total_videos"),
        sum("view_count").alias("total_views")
            )
    .orderBy(col("total_views").desc())
)

display(gold_category)

<img width="969" height="696" alt="image" src="https://github.com/user-attachments/assets/0c94c290-41f0-4daf-93fe-18aeeb520d4b" />


from pyspark.sql.functions import max, count, sum, col

# First, get one row per video/category with the maximum view_count
unique_videos = (
    saved_silver
    .groupBy("video_id", "category_name")
    .agg(max("view_count").alias("view_count"))
)

# Then, calculate category-level metrics from the deduplicated videos
gold_category = (
    unique_videos
    .groupBy("category_name")
    .agg(
        count("video_id").alias("total_videos"),
        sum("view_count").alias("total_views")
    )
    .orderBy(col("total_views").desc())
)

display(gold_category)

<img width="956" height="685" alt="image" src="https://github.com/user-attachments/assets/0142cf9e-4164-4d18-9bf2-b4a37a911042" />


# Save gold_category as a managed Delta table in the default Lakehouse
# Use a string table name instead of an undefined Python variable

gold_category.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable("gold_youtube_category")

print("Gold category table successfully created")


saved_gold = spark.read.table("gold_youtube_category")

print("Total categories:", saved_gold.count())

display(
    saved_gold.orderBy(col("total_views").desc())
)

<img width="731" height="677" alt="image" src="https://github.com/user-attachments/assets/4dd3fe2e-1079-42be-bd82-7218c5934c0d" />



<img width="351" height="372" alt="image" src="https://github.com/user-attachments/assets/df068e86-8309-4542-afe9-21293cb9a19c" />







