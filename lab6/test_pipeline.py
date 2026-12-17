import os
import pytest
from pyspark.sql import SparkSession
from pipeline import aggregate, gold_version

@pytest.fixture(scope="module")
def spark():
    os.environ.setdefault("SPARK_LOCAL_IP","127.0.0.1")
    session = SparkSession.builder.master("local[2]").appName("hw6-test").config("spark.ui.enabled","false").config("spark.sql.shuffle.partitions","2").getOrCreate()
    yield session
    session.stop()

def test_stacks_and_median(spark):
    df=spark.createDataFrame([("1",["a","b","c"],100.0,100.0),("2",["a","b"],200.0,200.0),("3",["a"],None,None)],"vacancy_id string, skills array<string>, salary_net_rub double, hw3_salary double")
    agg=aggregate(df)
    rows={(r.stack_size,tuple(r.stack)):r for r in agg.collect()}
    assert len(rows)==7
    assert rows[1,("a",)].vacancy_count==3
    assert rows[1,("a",)].salary_count==2
    assert rows[1,("a",)].median_raw==150
    assert rows[3,("a","b","c")].vacancy_count==1
    assert gold_version(agg,3).filter("median_rub is not null").count()==0
    assert gold_version(agg,2).filter("median_rub is not null").count()==3
