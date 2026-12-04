import argparse
from datetime import UTC, date, datetime

import pandas as pd
import pyspark.sql.functions as f
import requests
from loguru import logger
from pyspark.sql import DataFrame, SparkSession
from utils import Config, get_latest_date


def dedupe(df: DataFrame) -> DataFrame:

    duplicated: DataFrame = df.groupBy("date").count().filter(f.col("count") > 1)
    duplicate_count: int = duplicated.count()
    if duplicate_count == 0:
        return df

    # Collect rows into pandas representation for clean logging
    sample_rows: pd.DataFrame = duplicated.limit(20).toPandas()
    logger.info(
        f"Dropping {duplicate_count} duplicated rows. Sample:\n{sample_rows}",
    )

    return df.dropDuplicates(["date"])


def dropna(df: DataFrame) -> DataFrame:

    invalid_condition: f.Column = (f.col("value") == 0) | f.col("value").isNull()

    valid_df: DataFrame = df.filter(~invalid_condition)

    # Handle logging if invalid rows exist
    invalid_df: DataFrame = df.filter(invalid_condition)
    invalid_count: int = invalid_df.count()

    if invalid_count > 0:
        # Collect rows into pandas representation for clean logging
        sample_rows: pd.DataFrame = invalid_df.limit(20).toPandas()
        logger.info(
            f"Dropping {invalid_count} rows with nulls or 0s. Sample:\n{sample_rows}",
        )

    return valid_df


def dq(df: DataFrame) -> DataFrame:

    df = dedupe(df)
    df = dropna(df)

    return df


def get_usdblue(
    catalog: str,
    schema: str,
    table_name: str,
    start: str,
) -> pd.DataFrame:

    logger.info("Starting Fetch of USD MEP")

    spark: SparkSession = SparkSession.builder.getOrCreate()
    spark.catalog.setCurrentCatalog(catalog)
    spark.catalog.setCurrentDatabase(schema)

    if not start:
        logger.info("Start date not provided")
        if spark.catalog.tableExists(table_name):
            logger.info("Table exists, reading latest available date")
            latest: date = get_latest_date(spark, table_name)
            logger.info(f"Latest available date is {latest:%Y-%m-%d}")
            start = (latest + pd.offsets.BDay(1)).date()
            logger.info(f"Setting fetch start date as {start:%Y-%m-%d}")
        else:
            start = Config("usdblue").timeseries_start
            logger.info(f"Table does not exist, defaulting to {start:%Y-%m-%d}")

    headers: dict[str, str] = {
        "User-Agent": (
            "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) "
            "AppleWebKit/605.1.15 (KHTML, like Gecko) Version/18.5 "
            "Safari/605.1.15"
        ),
    }

    today: date = datetime.now(tz=UTC).date()

    if start > today:
        logger.warning("Start date is in the future, nothing to do. Exiting")
        return

    start = start.strftime("%Y-%m-%d")
    today: str = today.strftime("%Y-%m-%d")

    logger.info(f"Fetching data from {start} to {today}")

    res: requests.Response = requests.get(
        f"https://mercados.ambito.com//dolar//informal/grafico/{start}/{today}",
        headers=headers,
    )

    df = pd.DataFrame(res.json()[1:], columns=["date", "value"])
    df["date"] = pd.to_datetime(df["date"], format="%d/%m/%Y")

    fetched_row_count: int = len(df)
    logger.info(f"Fetched {fetched_row_count} rows")

    full_date_axis = pd.DataFrame(
        {"date": pd.date_range(start=start, end=today, freq="D")},
    )

    df: pd.DataFrame = df.merge(full_date_axis, how="outer", on=["date"]).assign(
        value=lambda x: x.value.ffill().bfill(),
    )

    fetched_row_count: int = len(df)
    logger.info(
        f"Forward filled weekends and BH for a total of {fetched_row_count} rows",
    )

    df["date"] = df["date"].dt.strftime("%Y-%m-%d")

    df: DataFrame = spark.createDataFrame(df).withColumn(
        "date",
        f.col("date").cast("date"),
    )

    if spark.catalog.tableExists(table_name):
        df: DataFrame = df.join(
            spark.table(table_name),
            on=["date"],
            how="left_anti",
        )
        new_dates_count: int = df.count()
        if new_dates_count != fetched_row_count:
            dropped: int = fetched_row_count - new_dates_count
            logger.info(
                f"Already have data for {dropped}/{fetched_row_count} days, "
                f"skipping those. Inserting {new_dates_count} new rows",
            )
            return

    df: DataFrame = dq(df)

    logger.info(f"The following rows will be inserted:\n {df.toPandas()}")

    df.write.mode("append").saveAsTable(table_name)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--catalog", type=str, required=True)
    parser.add_argument("--schema", type=str, required=True)
    parser.add_argument("--table", type=str, required=True)
    parser.add_argument("--start", type=str, required=False)
    args: argparse.Namespace = parser.parse_args()

    get_usdblue(args.catalog, args.schema, args.table, args.start)
