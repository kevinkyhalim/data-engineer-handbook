from pyspark.sql import SparkSession
from pyspark.sql.functions import broadcast, col, lit
from pyspark.storagelevel import StorageLevel

# Initialize Spark session with Iceberg support
spark = SparkSession.builder \
    .appName("Jupyter") \
    .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions") \
    .config("spark.sql.catalog.bootcamp", "org.apache.iceberg.spark.SparkCatalog") \
    .config("spark.sql.catalog.bootcamp.type", "hadoop") \
    .config("spark.sql.catalog.bootcamp.warehouse", "/path/to/warehouse") \
    .getOrCreate()

# Read CSV files
medals = spark.read.option("header", "true") \
                  .option("inferSchema", "true") \
                  .csv("/home/iceberg/data/medals.csv")
maps = spark.read.option("header", "true") \
               .option("inferSchema", "true") \
               .csv("/home/iceberg/data/maps.csv")


# 1. Disable automatic broadcast join
spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")

# Create temporary views
medals.createOrReplaceTempView("medals")
maps.createOrReplaceTempView("maps")

# 2. Explicitly broadcast JOINs
explicit_broadcast = medals.alias("med").join(broadcast(maps.alias("map"))) \
    .select(col("med.*"), col("map.*"))

explicit_broadcast.show()


# Bucket join tables
match_details_bucketed = spark.read.option("header", "true") \
                                .option("inferSchema", "true") \
                                .csv("/home/iceberg/data/match_details.csv")

matches_bucketed = spark.read.option("header", "true") \
                          .option("inferSchema", "true") \
                          .csv("/home/iceberg/data/matches.csv")

medal_matches_players_bucketed = spark.read.option("header", "true") \
                                    .option("inferSchema", "true") \
                                    .csv("/home/iceberg/data/medals_matches_players.csv")

# Create bucketed Iceberg tables
# For match_details_bucketed
spark.sql("DROP TABLE IF EXISTS bootcamp.match_details_bucketed")
bucketed_details_ddl = """
CREATE TABLE IF NOT EXISTS bootcamp.match_details_bucketed (
    match_id STRING,
    player_gamertag STRING,
    player_total_kills INTEGER,
    player_total_deaths INTEGER
)
USING iceberg
PARTITIONED BY (bucket(16, match_id))
"""
spark.sql(bucketed_details_ddl)

match_details_bucketed.select(
    col("match_id"), col("player_gamertag"),
    col("player_total_kills"), col("player_total_deaths")
).write.mode("append") \
 .bucketBy(16, "match_id") \
 .saveAsTable("bootcamp.match_details_bucketed")

# For matches_bucketed
spark.sql("DROP TABLE IF EXISTS bootcamp.matches_bucketed")
bucketed_ddl = """
CREATE TABLE IF NOT EXISTS bootcamp.matches_bucketed (
    match_id STRING,
    mapid STRING,
    is_team_game BOOLEAN,
    playlist_id STRING,
    completion_date TIMESTAMP
)
USING iceberg
PARTITIONED BY (completion_date, bucket(16, match_id))
"""
spark.sql(bucketed_ddl)

matches_bucketed.select(
    col("match_id"), col("mapid"), col("is_team_game"),
    col("playlist_id"), col("completion_date")
).write.mode("append") \
 .partitionBy("completion_date") \
 .bucketBy(16, "match_id") \
 .saveAsTable("bootcamp.matches_bucketed")

# For medals_matches_players_bucketed
spark.sql("DROP TABLE IF EXISTS bootcamp.medals_matches_players_bucketed")
bucketed_medal_matches_players_ddl = """
CREATE TABLE IF NOT EXISTS bootcamp.medals_matches_players_bucketed (
    match_id STRING,
    player_gamertag STRING,
    medal_id STRING,
    count INTEGER
)
USING iceberg
PARTITIONED BY (bucket(16, match_id))
"""
spark.sql(bucketed_medal_matches_players_ddl)

medal_matches_players_bucketed.select(
    col("match_id"), col("player_gamertag"),
    col("medal_id"), col("count")
).write.mode("append") \
 .bucketBy(16, "match_id") \
 .saveAsTable("bootcamp.medals_matches_players_bucketed")

# Perform the join
match_bucket_join = spark.sql("""
    SELECT 
        mdb.match_id,
        mdb.player_gamertag,
        mdb.player_total_kills,
        mdb.player_total_deaths,
        mb.mapid,
        mb.is_team_game,
        mb.playlist_id,
        mb.completion_date,
        mmpb.medal_id,
        mmpb.count
    FROM bootcamp.match_details_bucketed mdb 
    JOIN bootcamp.matches_bucketed mb
        ON mdb.match_id = mb.match_id
    JOIN bootcamp.medals_matches_players_bucketed mmpb
        ON mdb.match_id = mmpb.match_id
        AND mdb.player_gamertag = mmpb.player_gamertag
""")

match_bucket_join.show(5)

# Create views
match_bucket_join.createOrReplaceTempView("match_medals_players_joined")


# Aggregate the joined data frame
# 1. Which player averages the most kills per game?
player_avg_kill = spark.sql("""
    SELECT 
        player_gamertag,
        AVG(player_total_kills) as player_avg_kills
    FROM match_medals_players_joined
    GROUP BY
        player_gamertag
    ORDER BY
        player_avg_kills DESC
""")

player_avg_kill.show(5)

# 2. Which playlist gets played the most?
most_played_playlist = spark.sql("""
    SELECT 
        playlist_id,
        COUNT(DISTINCT(match_id)) as no_of_plays
    FROM match_medals_players_joined
    GROUP BY
        playlist_id
    ORDER BY
        no_of_plays DESC
""")

most_played_playlist.show(5)

# 3. Which map gets played the most?
most_played_map = spark.sql("""
    SELECT 
        mapid,
        COUNT(DISTINCT(match_id)) as no_of_plays
    FROM match_medals_players_joined
    GROUP BY
        mapid
    ORDER BY
        no_of_plays DESC
""")

most_played_map.show(5)

# 4. Which map do players get the most Killing Spree medals on?
map_with_most_kp = spark.sql("""
    SELECT 
        mapid,
        SUM(count) as no_of_kp_medals
    FROM match_medals_players_joined mmpj
    LEFT JOIN medals m
        ON mmpj.medal_id = m.medal_id
    WHERE
        m.name = "Killing Spree"
    GROUP BY
        mapid
    ORDER BY
        no_of_kp_medals DESC
""")

map_with_most_kp.show(5)


# Try different sortWithinPartitions to see which has the smallest data size
start_df = match_bucket_join.repartition(16, col("match_id"))
first_sort_df = start_df.sortWithinPartitions(col("playlist_id"))
second_sort_df = start_df.sortWithinPartitions(col("mapid"))
third_sort_df = start_df.sortWithinPartitions(col("playlist_id"), col("mapid"))

def estimate_size(df):
    # Write to temp location and measure disk size
    temp_path = "/tmp/size_estimation_temp"
    df.write.mode("overwrite").parquet(temp_path)
    
    # Calculate directory size
    total_size = 0
    for dirpath, _, filenames in os.walk(temp_path):
        for f in filenames:
            fp = os.path.join(dirpath, f)
            total_size += os.path.getsize(fp)
    
    # Clean up
    spark.sparkContext._jvm.org.apache.hadoop.fs.FileSystem.get(
        spark.sparkContext._jsc.hadoopConfiguration()
    ).delete(spark.sparkContext._jvm.org.apache.hadoop.fs.Path(temp_path), True)
    
    return total_size

# Then use it like this:
df_size_initial = estimate_size(match_bucket_join)
df_size_unsorted = estimate_size(start_df)
df_size_sorted1 = estimate_size(first_sort_df)
df_size_sorted2 = estimate_size(second_sort_df)
df_size_sorted3 = estimate_size(third_sort_df)

print(f"Estimated size of the initial dataFrame = {df_size_initial/1000000} mb")
print(f"Estimated size of the unsorted dataFrame = {df_size_unsorted/1000000} mb")
print(f"Estimated size of the 1st sorted dataFrame = {df_size_sorted1/1000000} mb")
print(f"Estimated size of the 2nd sorted dataFrame = {df_size_sorted2/1000000} mb")
print(f"Estimated size of the 3rd sorted dataFrame = {df_size_sorted3/1000000} mb")