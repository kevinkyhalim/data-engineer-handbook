from chispa.dataframe_comparer import *
from pyspark.sql.types import *
from pyspark.sql.functions import to_date
from datetime import date

# where the job file we want is from
from ..jobs.user_devices_cum_datelist_job import do_datelist_transformation
from collections import namedtuple

# ("tuple_name", "col1 col2 col3 ... coln")
Devices = namedtuple("Devices", "device_id browser_type")
Events = namedtuple("Events", "user_id device_id event_time")
User_Devices_Cum = namedtuple("User_Devices_Cum", "user_id browser_type device_activity_datelist date")
Result = namedtuple("Result", "user_id browser_type dates_active date")

events_schema = StructType([
        StructField("user_id", IntegerType()),
        StructField("device_id", StringType()),
        StructField("event_time", StringType())  # or TimestampType() if preferred
    ])

cumulated_schema = StructType([
        StructField("user_id", IntegerType()),
        StructField("browser_type", StringType()),
        StructField("device_activity_datelist", ArrayType(StringType())),
        StructField("date", StringType())  # or DateType()
    ])

result_schema = StructType([
        StructField("user_id", IntegerType()),
        StructField("browser_type", StringType()),
        StructField("dates_active", ArrayType(DateType())),
        StructField("date", DateType())  # or DateType()
    ])

def test_do_datelist_transformation(spark):
    # Create test devices data
    devices_data = [Devices("d1", "chrome"), 
                    Devices("d2", "firefox")]
    devices_df = spark.createDataFrame(devices_data)

    # Create test events data
    events_data = [
        Events(1, "d1", "2023-01-31 10:00:00"),
        Events(1, "d2", "2023-01-31 11:00:00")
    ]
    events_df = spark.createDataFrame(events_data, schema=events_schema)

    # Create test cumulative data
    cumulated_data = [
        User_Devices_Cum(1, "chrome", ["2023-01-30", "2023-01-29"], "2023-01-30")
    ]
    user_devices_cumulated_df = spark.createDataFrame(cumulated_data, schema=cumulated_schema)
    user_devices_cumulated_df = user_devices_cumulated_df.withColumn("date", to_date("date", "yyyy-MM-dd"))
    # Run transformation
    actual_df = do_datelist_transformation(spark, devices_df, events_df, user_devices_cumulated_df)
    
    expected_output = [
        Result(
            user_id=1,
            browser_type='chrome',
            dates_active=[
                date(2023, 1, 31),  # Using date object instead of string
                date(2023, 1, 30),
                date(2023, 1, 29)
        ],
        date=date(2023, 1, 31)
        ),
        Result(
            user_id=1,
            browser_type='firefox',
            dates_active=[
                date(2023, 1, 31)
        ],
        date=date(2023, 1, 31)
        ),
    ]
    expected_df = spark.createDataFrame(expected_output, schema = result_schema)
    # this function is under chispa
    assert_df_equality(actual_df, expected_df, ignore_nullable=True)