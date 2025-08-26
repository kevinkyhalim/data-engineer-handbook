import pytest
from pyspark.sql import SparkSession

# gives spark, anytime spark is being referenced
@pytest.fixture(scope='session')
def spark():
    return SparkSession.builder \
      .master("local") \
      .appName("chispa") \
      .getOrCreate()