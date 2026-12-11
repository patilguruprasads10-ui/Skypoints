from datetime import date, datetime
import pytest
from pyspark.sql import SparkSession
from skypoints_pipeline.transforms import (
    parse_raw_pipe_lines,
    enrich_staging_metrics,
    validate_members,
    flatten_redemptions,
)
from skypoints_pipeline.country_router import apply_country_updates


@pytest.fixture(scope="session")
def spark():
    return (
        SparkSession.builder.master("local[1]")
        .appName("skypoints-tests")
        .getOrCreate()
    )


def test_parse_and_enrich_flat_records(spark):
    rows = [
        ("|H|Member_Name|Member_Id|Enrollment_Date|Last_Flight_Date|Tier_Code|Agent_Name|State|Country|Post_Code|DOB|Is_Active", datetime(2024, 1, 10, 8, 0), "feed1.txt"),
        ("|D|Elena | 223457|20101012|20240101|GLD | Sam | CA | USA | 90001 | 03051985|A", datetime(2024, 1, 10, 8, 0), "feed1.txt"),
        ("|D|Jacob|2256|20101012|20230101|SLV | Sam | VIC|AU|3000|3051985|A", datetime(2024, 1, 10, 8, 0), "feed1.txt"),
    ]
    raw_df = spark.createDataFrame(rows, ["raw_line", "record_ts", "source_file_name"])
    parsed = parse_raw_pipe_lines(raw_df)
    enriched = enrich_staging_metrics(parsed, as_of_date="2024-01-15").collect()

    assert len(enriched) == 2
    by_id = {r["member_id"]: r for r in enriched}

    assert by_id["223457"]["member_name"] == "Elena"
    assert by_id["223457"]["age"] == 38
    assert by_id["223457"]["stale_member_flag"] is False

    assert by_id["2256"]["country_code"] == "AUS"
    assert by_id["2256"]["date_of_birth"] == date(1985, 3, 5)
    assert by_id["2256"]["stale_member_flag"] is True


def test_validation_catches_invalid_dates_and_missing_keys(spark):
    rows = [
        ("|D||223457|20101012|20240101|GLD|Sam|CA|USA|90001|03051985|A", datetime(2024, 1, 10, 8, 0), "feed1.txt"),
        ("|D|Jonnathan|2|2021-13-13|20220105|GLD|Sam|VIC|AUS|3000|19971213|A", datetime(2024, 1, 10, 8, 0), "feed1.txt"),
        ("|D|Mike|1|20220511|20220801|PLT|Sam|VIC|AUS|3000||A", datetime(2024, 1, 10, 8, 0), "feed1.txt"),
    ]
    raw_df = spark.createDataFrame(rows, ["raw_line", "record_ts", "source_file_name"])
    enriched = enrich_staging_metrics(parse_raw_pipe_lines(raw_df), as_of_date="2024-01-15")
    valid_df, quarantine_df = validate_members(enriched, as_of_date="2024-01-15")

    assert valid_df.count() == 1
    assert valid_df.collect()[0]["member_id"] == "1"

    reasons = {r["dq_failure_reason"] for r in quarantine_df.collect()}
    assert reasons == {"MISSING_MEMBER_NAME", "INVALID_ENROLLMENT_DATE"}


def test_latest_record_wins_country_move(spark):
    day1_rows = [
        ("|D|Elena|223457|20101012|20240101|GLD|Sam|CA|USA|90001|03051985|A", datetime(2024, 1, 10, 8, 0), "day1.txt"),
    ]
    day2_rows = [
        ("|D|Elena|223457|20101012|20240112|PLT|Sam|KA|IND|560001|03051985|A", datetime(2024, 1, 11, 8, 0), "day2.txt"),
    ]

    day1_df = enrich_staging_metrics(parse_raw_pipe_lines(spark.createDataFrame(day1_rows, ["raw_line", "record_ts", "source_file_name"])), "2024-01-15")
    tables = apply_country_updates({}, day1_df)
    assert tables["USA"].count() == 1

    day2_df = enrich_staging_metrics(parse_raw_pipe_lines(spark.createDataFrame(day2_rows, ["raw_line", "record_ts", "source_file_name"])), "2024-01-15")
    tables = apply_country_updates(tables, day2_df)

    assert tables["USA"].count() == 0
    assert tables["IND"].count() == 1
    assert tables["IND"].collect()[0]["tier_code"] == "PLT"


def test_flatten_redemptions_json(spark):
    sample_json = '''
    {
      "member id": "223457",
      "feed_date": "20240115",
      "redemptions": [
        { "txn_id": "RX10091", "txn_date": "20240110", "partner": "AeroLink", "miles_redeemed": 12000, "status": "COMPLETED" },
        { "txn_id": "RX10092", "txn_date": "20240113", "partner": "SkyPoints", "miles_redeemed": 5000, "status": "PENDING" }
      ]
    }
    '''
    raw_json_df = spark.read.json(spark.sparkContext.parallelize([sample_json]))
    flat_df = flatten_redemptions(raw_json_df).orderBy("txn_id").collect()

    assert len(flat_df) == 2
    assert flat_df[0]["txn_id"] == "RX10091"
    assert flat_df[0]["member_id"] == "223457"
    assert flat_df[0]["miles_redeemed"] == 12000
