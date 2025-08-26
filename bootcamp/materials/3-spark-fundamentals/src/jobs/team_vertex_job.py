from pyspark.sql import SparkSession

# note that spark and postgresql have slightly different syntax
query = """

WITH teams_deduped AS (
    SELECT *, ROW_NUMBER() OVER(PARTITION BY team_id ORDER BY team_id) as row_num
    FROM teams
)
SELECT
    team_id AS identifier,
    'team' AS `type`, -- previously 'team'::vertex_type AS type
    map( -- previously using json_build_object()
        'abbreviation', abbreviation,
        'nickname', nickname,
        'city', city,
        'arena', arena,
        'year_founded', CAST(yearfounded AS STRING)
        ) AS properties
FROM teams_deduped
WHERE row_num = 1

"""

def do_team_vertex_transformation(spark, dataframe):
    dataframe.createOrReplaceTempView("teams")
    return spark.sql(query)

# copy pasterd from players_scd_job.py
# hence why the naming convention is not consistent
def main():
    spark = SparkSession.builder \
        .master("local") \
        .appName("players_scd") \
        .getOrCreate()
    output_df = do_team_vertex_transformation(spark, spark.table("players"))
    output_df.write.mode("overwrite").insertInto("players_scd")
