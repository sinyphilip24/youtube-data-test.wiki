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


