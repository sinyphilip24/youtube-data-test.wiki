1. data ingestion of 2500 records, displaying 5 recs.

# Read the JSONL file from the Bronze folder
df = spark.read.json("Files/Bronze/youtube_trending_5000.jsonl")

# Count the records
print("Total records:", df.count())

# Show the first 5 records
display(df.limit(5))

<img width="1146" height="531" alt="image" src="https://github.com/user-attachments/assets/81ad375b-b8ef-4ec6-96a7-ef252897a7a1" />




from pyspark.sql.functions import col, count

# Group records by video ID
video_duplicates = (
    df.groupBy("video_id")
      .agg(count("*").alias("record_count"))
      .filter(col("record_count") > 1)
)

# Count how many video IDs appear more than once
print(
    "Video IDs appearing multiple times:",
    video_duplicates.count()
)

# Display some examples
display(video_duplicates.orderBy(col("record_count").desc()).limit(10))

<img width="941" height="512" alt="image" src="https://github.com/user-attachments/assets/f02e1fc1-a6ed-4bfc-9775-56fde09c0075" />


# Find all records belonging to repeated video IDs
repeated_records = df.join(
    video_duplicates.select("video_id"),
    on="video_id",
    how="inner"
)

# Display the important columns
display(
    repeated_records.select(
        "video_id",
        "title",
        "trending_region",
        "collected_at",
        "view_count"
    ).orderBy("video_id", "collected_at")
)

<img width="969" height="577" alt="image" src="https://github.com/user-attachments/assets/f17e7cdc-2fcc-45d6-b28b-4c3ce9931da7" />


from pyspark.sql.functions import count, col

duplicate_observations = (
 df.groupby("video_id", "trending_region", "collected_at")
 .agg(count("*").alias("record_count"))
 .filter(col("record_count")>1)

)
print(
"Duplicate observation groups:",
duplicate_observations.count()

)

display(duplicate_observations)

<img width="1025" height="637" alt="image" src="https://github.com/user-attachments/assets/495f9be3-d920-424b-9c18-416f67b2bc5c" />

from pyspark.sql.functions import to_timestamp

# Convert string timestamps to proper timestamp type in a new DataFrame
silver_df = (
    df.withColumn("published_at", to_timestamp("published_at"))
      .withColumn("collected_at", to_timestamp("collected_at"))
)

# Inspect the updated schema to verify the types
silver_df.printSchema()

# Preview a few rows to confirm values look correct
display(
    silver_df.select(
        "video_id",
        "published_at",
        "collected_at"
    ).limit(5)
)

<img width="968" height="684" alt="image" src="https://github.com/user-attachments/assets/45416e54-a498-4569-bccf-b08e3883556c" />


print(
    "Invalid published at:",
    silver_df.filter(col("published_at").isNull()).count()
)

print(
    "Invalid collected at:",
    silver_df.filter(col("collected_at").isNull()).count()
)

<img width="984" height="337" alt="image" src="https://github.com/user-attachments/assets/b35e03ad-be8c-4b1d-8662-d6f9c3a139ce" />


from pyspark.sql.functions import trim, when, lit

silver_df = silver_df.withColumn(
"description",
when (
    col("description").isNull() |
    (trim(col("description")) ==""),
    lit("")
).otherwise(trim(col("description")))
)

print(
    "Null description:",
    silver_df.filter(col("description").isNull()).count()
)

print("Silver records:", silver_df.count())

<img width="999" height="559" alt="image" src="https://github.com/user-attachments/assets/efd4d945-6031-46da-895a-b25e5b07ec33" />


numeric_columns =[
    "view_count",
    "like_count",
    "comment_count",
    "duration_seconds"
]

for column_name in numeric_columns:
    invalid_count = silver_df.filter(
        col(column_name) < 0
    ).count()

    print(column_name, ":", invalid_count)

<img width="983" height="432" alt="image" src="https://github.com/user-attachments/assets/e28fe94f-473c-45c8-80d7-f686f48f6979" />

from pyspark.sql.functions import current_timestamp

silver_df = silver_df.withColumn("processed_at", current_timestamp()
)

display(
silver_df.select(
        "video_id",
        "collected_at",
        "processed_at"
    ).limit(5)
)

<img width="1013" height="585" alt="image" src="https://github.com/user-attachments/assets/fe9dd38e-d183-4fbe-90d3-42101ebd967d" />

silver_df.write \
.format("delta") \
.mode("overwrite") \
.saveAsTable("silver_youtube_videos")

print("Siler Delta table created successfully")

<img width="967" height="269" alt="image" src="https://github.com/user-attachments/assets/b36bc3cc-38f8-40fa-b5cf-3b28a0482dae" />


silver_df.createOrReplaceTempView("silver_youtube_ready")

saved_silver = spark.read.table("silver_youtube_videos")

print("Silver records:", saved_silver.count())
print("Silver columns:", len(saved_silver.columns))

display(saved_silver.limit(5))

<img width="981" height="268" alt="image" src="https://github.com/user-attachments/assets/ed232f76-412b-4ecf-9079-89d9900b78de" />











