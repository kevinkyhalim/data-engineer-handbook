from pyspark.sql import SparkSession

# note that spark and postgresql have slightly different syntax
query = """

WITH last_season AS (
    SELECT * FROM players
    WHERE current_season = 1997

), this_season AS (
    SELECT * FROM player_seasons
    WHERE season = 1998
)
SELECT
        COALESCE(ls.player_name, ts.player_name) as player_name,
        COALESCE(ls.height, ts.height) as height,
        COALESCE(ls.college, ts.college) as college,
        COALESCE(ls.country, ts.country) as country,
        COALESCE(ls.draft_year, ts.draft_year) as draft_year,
        COALESCE(ls.draft_round, ts.draft_round) as draft_round,
        COALESCE(ls.draft_number, ts.draft_number) as draft_number,
        CASE 
            WHEN ls.season_stats IS NULL AND ts.season IS NULL THEN ARRAY()
            WHEN ls.season_stats IS NULL THEN ARRAY(NAMED_STRUCT(
            'season', ts.season,
            'gp', ts.gp,
            'pts', ts.pts,
            'reb', ts.reb,
            'ast', ts.ast
            ))
            WHEN ts.season IS NULL THEN ls.season_stats
            ELSE concat( ls.season_stats,
            ARRAY(NAMED_STRUCT(
                'season', ts.season,
                'gp', ts.gp,
                'pts', ts.pts,
                'reb', ts.reb,
                'ast', ts.ast
                ))
            )
        END as season_stats,
         CASE
             WHEN ts.season IS NOT NULL THEN
                 (CASE WHEN ts.pts > 20 THEN 'star'
                    WHEN ts.pts > 15 THEN 'good'
                    WHEN ts.pts > 10 THEN 'average'
                    ELSE 'bad' END)
             ELSE ls.scoring_class
         END as scoring_class,
         ts.season IS NOT NULL as is_active,
		COALESCE (ts.season, ls.current_season+1) as current_season
    FROM last_season ls
    FULL OUTER JOIN this_season ts
        ON ls.player_name = ts.player_name
"""

def do_struct_transformation(spark, player_seasons_df, players_df):
    player_seasons_df.createOrReplaceTempView("player_seasons")
    players_df.createOrReplaceTempView("players")
    return spark.sql(query)

def main():
    spark = SparkSession.builder \
        .master("local") \
        .appName("players") \
        .getOrCreate()
    output_df = do_struct_transformation(spark, spark.table("player_seasons"), spark.table("players"))
    output_df.write.mode("overwrite").insertInto("players")
