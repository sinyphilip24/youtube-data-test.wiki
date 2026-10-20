
Views tell us how widely a video has been watched, but engagement tells us how actively viewers interact with it.

We'll calculate:
\[
\text{Engagement Rate (\%)}=\frac{\text{Likes + Comments}}{\text{Views}}\times100
\]

For example, a video with 100,000 views, 5,000 likes and 500 comments has an engagement rate of 5.5%.


from pyspark.sql.functions import row_number, desc, round
from pyspark.sql.window import Window

# Select the latest observation for each video
video_window = Window.partitionBy("video_id").orderBy(
    desc("collected_at"),
    desc("view_count")
)

latest_videos = (
    saved_silver
    .withColumn("row_num", row_number().over(video_window))
    .filter(col("row_num") == 1)
    .drop("row_num")
)

# Calculate engagement rate
gold_engagement = latest_videos.withColumn(
    "engagement_rate",
    when(
        col("view_count") > 0,
        round(
            (col("like_count") + col("comment_count"))
            / col("view_count") * 100,
            2
        )
    )
)

display(
    gold_engagement.select(
        "video_id",
        "title",
        "category_name",
        "view_count",
        "like_count",
        "comment_count",
        "engagement_rate"
    ).orderBy(col("engagement_rate").desc()).limit(10)
)


<img width="1123" height="681" alt="image" src="https://github.com/user-attachments/assets/d9ee7f42-ee50-4977-8c8a-3cb763998f5b" />

One limitation: likes and comments are only a proxy for engagement. This isn't YouTube's official engagement metric, and we don't have watch-time data.
Validate the engagement calculation
Before saving this Gold table, let's check the results.

print("Unique videos:", gold_engagement.count())

print(
    "Null engagement rates:",
    gold_engagement.filter(
        col("engagement_rate").isNull()
    ).count()
)

display(
    gold_engagement.select(
        "engagement_rate"
    ).summary()
)

<img width="674" height="773" alt="image" src="https://github.com/user-attachments/assets/f4d6b437-1b78-4872-9784-88777cfa2320" />


gold_engagement.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable("gold_youtube_engagement")

print("Gold engagement table saved successfully!")

saved_engagement = spark.read.table("gold_youtube_engagement")

print("Saved records:", saved_engagement.count())

display(
    saved_engagement.select(
        "title",
        "category_name",
        "view_count",
        "engagement_rate"
    ).orderBy(col("engagement_rate").desc()).limit(10)
)

<img width="597" height="633" alt="image" src="https://github.com/user-attachments/assets/ddad4428-bf5a-40bd-aae9-17a59f2cb604" />

Check how many videos actually have 0% engagement


print(
    "Videos with 0% engagement:",
    gold_engagement.filter(
        col("engagement_rate") == 0
    ).count()
)

print(
    "Videos with positive engagement:",
    gold_engagement.filter(
        col("engagement_rate") > 0
    ).count()
)

<img width="605" height="478" alt="image" src="https://github.com/user-attachments/assets/461b79da-010e-4380-8e8c-76e3b6e1b96b" />

gold_engagement.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable("gold_youtube_engagement")

print("Gold engagement table saved successfully!")

<img width="643" height="216" alt="image" src="https://github.com/user-attachments/assets/716a6414-eab0-420a-ab2a-9f85a3d8b311" />


<html>
<body>
<!--StartFragment-->
Gold table | Records | Purpose
-- | -- | --
gold_youtube_category | One row per category | Category popularity analysis
gold_youtube_engagement | 1,952 | Video engagement analysis

<!--EndFragment-->
</body>
</html>




