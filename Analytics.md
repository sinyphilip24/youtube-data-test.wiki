We want to answer three questions:
1. How many unique videos were collected in each region?
2. What is the average view count of those videos?
3. What is the highest observed view count in each region?


from pyspark.sql.functions import avg, max, countDistinct, round

gold_region = (
    saved_silver
    .groupBy("trending_region")
    .agg(
        countDistinct("video_id").alias("total_videos"),
        round(avg("view_count"), 2).alias("avg_views"),
        max("view_count").alias("max_views")
    )
    .orderBy(col("total_videos").desc())
)
display(gold_region)
<img width="609" height="676" alt="image" src="https://github.com/user-attachments/assets/d73afae2-c1de-4ba9-92e9-0f0cced360dd" />





Japan has the highest average overall view count among videos collected in each region.

This does not mean Japanese viewers watched more videos than Australian viewers. YouTube's view_count is generally a video's global view count, not the views originating in that country.


Most regions have approximately 197–200 unique videos, but Spain has only 116.

This could reflect differences in the API results, collection process or available videos. We shouldn't assume why without investigating.

Also, our current avg_views calculation averages observations. If the same video was collected twice in one region at different times, it could influence the average more than other videos.




<img width="632" height="476" alt="image" src="https://github.com/user-attachments/assets/edd4e37c-421b-4735-bca6-b7f3f8542583" />


One important observation: Australia (AU) now appears first, with an average of 1,989,726.02 views. Japan (JP) has 207,936.25 average views.

However, your output is currently ordered by total_videos, not avg_views, because Australia is at the top while Japan is at the bottom

lets save the third delta table 

gold_region.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable("gold_youtube_region")

print("Regional Gold table saved successfully!")

<html>
<body>
<!--StartFragment-->
Table | Analysis
-- | --
gold_youtube_category | Category popularity
gold_youtube_engagement | Video engagement rates
gold_youtube_region | Regional trending comparisons

<!--EndFragment-->
</body>
</html>

<img width="629" height="676" alt="image" src="https://github.com/user-attachments/assets/c196a57a-bbb6-4682-a3f8-0105d63cce1b" />
