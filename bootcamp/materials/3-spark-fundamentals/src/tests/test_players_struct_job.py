from chispa.dataframe_comparer import *
from pyspark.sql import SparkSession
from pyspark.sql.types import *
from datetime import date
import pytest

from ..jobs.players_struct_job import do_struct_transformation
from collections import namedtuple

# Define test data structures
Player = namedtuple("Player", "player_name height college country draft_year draft_round draft_number current_season season_stats scoring_class is_active")
PlayerSeason = namedtuple("PlayerSeason", "player_name height college country draft_year draft_round draft_number season gp pts reb ast")
Result = namedtuple("Result", "player_name height college country draft_year draft_round draft_number season_stats scoring_class is_active current_season")

# Define custom types for complex fields
season_stats_type = StructType([
    StructField("season", IntegerType()),
    StructField("gp", IntegerType()),
    StructField("pts", FloatType()),
    StructField("reb", FloatType()),
    StructField("ast", FloatType())
])

scoring_class_type = StringType()

def test_player_season_transformation(spark):
    # Create test data for yesterday (season 1997)
    yesterday_data = [
        Player(
            player_name="Michael Jordan",
            height=1.98,
            college="North Carolina",
            country="USA",
            draft_year=1984,
            draft_round=1,
            draft_number=3,
            current_season=1997,
            season_stats=[(1997, 82, 28.7, 5.8, 3.5)],
            scoring_class="star",
            is_active=True
        ),
        Player(
            player_name="Dennis Rodman",
            height=2.01,
            college="Southeastern Oklahoma State",
            country="USA",
            draft_year=1986,
            draft_round=2,
            draft_number=27,
            current_season=1997,
            season_stats=[(1997, 55, 5.7, 14.3, 2.1)],
            scoring_class="bad",
            is_active = True
        )
    ]

    # Create test data for today (season 1998)
    today_data = [
        PlayerSeason(
            player_name="Michael Jordan",
            height=1.98,
            college="North Carolina",
            country="USA",
            draft_year=1984,
            draft_round=1,
            draft_number=3,
            season=1998,
            gp=60,
            pts=22.9,
            reb=5.7,
            ast=5.2
        ),
        PlayerSeason(
            player_name="Kobe Bryant",
            height=1.98,
            college=None,
            country="USA",
            draft_year=1996,
            draft_round=1,
            draft_number=13,
            season=1998,
            gp=68,
            pts=28.5,
            reb=5.9,
            ast=5.0
        )
    ]

    # Create expected result data
    expected_output = [
        Result(
            player_name="Dennis Rodman",
            height=2.01,
            college="Southeastern Oklahoma State",
            country="USA",
            draft_year=1986,
            draft_round=2,
            draft_number=27,
            season_stats=[(1997, 55, 5.7, 14.3, 2.1)],
            scoring_class="bad",
            is_active=False,
            current_season=1998
        ),
        Result(
            player_name="Kobe Bryant",
            height=1.98,
            college=None,
            country="USA",
            draft_year=1996,
            draft_round=1,
            draft_number=13,
            season_stats=[(1998, 68, 28.5, 5.9, 5.0)],
            scoring_class="star",
            is_active=True,
            current_season=1998
        ),
         Result(
            player_name="Michael Jordan",
            height=1.98,
            college="North Carolina",
            country="USA",
            draft_year=1984,
            draft_round=1,
            draft_number=3,
            season_stats=[(1997, 82, 28.7, 5.8, 3.5), (1998, 60, 22.9, 5.7, 5.2)],
            scoring_class="star",
            is_active=True,
            current_season=1998
        )
    ]

    # Create DataFrames with proper schemas
    yesterday_schema = StructType([
        StructField("player_name", StringType()),
        StructField("height", FloatType()),
        StructField("college", StringType()),
        StructField("country", StringType()),
        StructField("draft_year", IntegerType()),
        StructField("draft_round", IntegerType()),
        StructField("draft_number", IntegerType()),
        StructField("current_season", IntegerType()),
        StructField("season_stats", ArrayType(season_stats_type)),
        StructField("scoring_class", scoring_class_type),
        StructField("is_active", BooleanType())
    ])

    today_schema = StructType([
        StructField("player_name", StringType()),
        StructField("height", FloatType()),
        StructField("college", StringType()),
        StructField("country", StringType()),
        StructField("draft_year", IntegerType()),
        StructField("draft_round", IntegerType()),
        StructField("draft_number", IntegerType()),
        StructField("season", IntegerType()),
        StructField("gp", IntegerType()),
        StructField("pts", FloatType()),
        StructField("reb", FloatType()),
        StructField("ast", FloatType())
    ])

    result_schema = StructType([
        StructField("player_name", StringType()),
        StructField("height", FloatType()),
        StructField("college", StringType()),
        StructField("country", StringType()),
        StructField("draft_year", IntegerType()),
        StructField("draft_round", IntegerType()),
        StructField("draft_number", IntegerType()),
        StructField("season_stats", ArrayType(season_stats_type)),
        StructField("scoring_class", scoring_class_type),
        StructField("is_active", BooleanType()),
        StructField("current_season", IntegerType())
    ])

    players_df = spark.createDataFrame(yesterday_data, schema=yesterday_schema)
    player_seasons_df = spark.createDataFrame(today_data, schema=today_schema)

    actual_df = do_struct_transformation(spark, player_seasons_df, players_df)

    expected_df = spark.createDataFrame(expected_output, schema = result_schema)
    # Compare results
    assert_df_equality(actual_df, expected_df, ignore_nullable=True)