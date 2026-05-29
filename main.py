__author__ = "Dheeraj"
__date__ = "2026-03-30"
__version__ = "1.0.0"
__description__ = "ETL pipeline to generate availability analytics summaries"

import os
import time
from datetime import datetime, timedelta

from dotenv import load_dotenv
load_dotenv()

from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.window import Window
import pandas as pd

from helper import *


# ---------------------------------------------------------------------------
# Spark session + GCS config
# ---------------------------------------------------------------------------

spark = SparkSession.builder \
    .appName('availability-tool-summary') \
    .config("spark.ui.port", "4040") \
    .config("spark.driver.bindAddress", "0.0.0.0") \
    .config("spark.driver.host", "localhost") \
    .config("spark.jars", "/opt/spark/jars/mysql-connector-j-8.3.0.jar,/opt/spark/jars/gcs-connector-hadoop3-latest.jar") \
    .getOrCreate()

spark._jsc.hadoopConfiguration().set("fs.gs.impl", "com.google.cloud.hadoop.fs.gcs.GoogleHadoopFileSystem")
spark._jsc.hadoopConfiguration().set("fs.AbstractFileSystem.gs.impl", "com.google.cloud.hadoop.fs.gcs.GoogleHadoopFS")
spark._jsc.hadoopConfiguration().set("google.cloud.auth.service.account.enable", "true")
spark._jsc.hadoopConfiguration().set("google.cloud.auth.service.account.json.keyfile", os.getenv("GCS_KEY_FILE"))

spark.conf.set("spark.sql.legacy.parquet.nanosAsLong", "true")
bucket_name = os.getenv("GCS_BUCKET_NAME")


# ---------------------------------------------------------------------------
# Pipeline constants
# ---------------------------------------------------------------------------

ENTITY_TYPES = [
    "Overall-Summary",
    "Own-SKU-Availability",
    "Availabilityby-SKU-Overtime",
    "Competition-OOS",
    "Competition-Availability",
    "OOS-Products-Today",
    "Darkstore-Listing-Gaps",
    "Availability-Score",
]

DATE_RANGE = [0, 7, 30, 90]

db = DataHandler(spark=spark)

# Load customer list from environment variable (comma-separated)
# e.g. CUSTOMER_LIST=brand-a,brand-b in your .env file
customer_list = [c.strip() for c in os.getenv("CUSTOMER_LIST", "").split(",") if c.strip()]


# ---------------------------------------------------------------------------
# Mapping / enrichment
# ---------------------------------------------------------------------------

def get_all_mapping(customer):
    customer = customer.lower()
    print(" reading mapping tables ".center(100, "!"))
    oem_codes_df = spark.read.parquet(
        f"gs://{bucket_name}/ecomm-mappping/config_customer_oem_codes/config_customer_oem_codes.parquet"
    ).filter(lower(col("customer")) == customer)
    location_dashboard_df = spark.read.parquet(
        f"gs://{bucket_name}/ecomm-mappping/config_customer_location_dashboard/config_customer_location_dashboard.parquet"
    ).filter(lower(col("customer")) == customer)
    mapping_df = spark.read.parquet(
        f"gs://{bucket_name}/ecomm-mappping/config_customer_mapping/config_customer_mapping.parquet"
    ).filter(lower(col("customer")) == customer)
    title_mapping_df = spark.read.parquet(
        f"gs://{bucket_name}/ecomm-mappping/config_title_mapping_table/config_title_mapping_table.parquet"
    )
    print("completed reading mapping tables".center(100, "!"))

    location_dashboard_df = location_dashboard_df.select("customer", "pincode", "city")
    mapping_df = mapping_df.select(
        "customer", "product_code", "brand", "brand_type", "sub_brand", "variant",
        "sku", "sku_unit", "core_sku", "oem_code", "category", "sub_category",
    )
    title_mapping_df = title_mapping_df.select("product_code", "title_local")
    oem_codes_df = oem_codes_df.select("customer", "oem_code", "oem_code_group")
    oem_codes_df = oem_codes_df.fillna("NA_TEST", subset=["oem_code"])
    mapping_df = mapping_df.fillna("NA_TEST", subset=["oem_code"])
    oem_codes_df = oem_codes_df.dropDuplicates(subset=["customer", "oem_code"])

    print("joining mapping tables".center(100, "!"))
    df_map_title = mapping_df.alias("mapping_df").join(
        title_mapping_df.alias("title_mapping_df"),
        col("mapping_df.product_code") == col("title_mapping_df.product_code"),
        how="left",
    ).select("mapping_df.*", "title_mapping_df.title_local")

    final_mapping_df = df_map_title.alias("df_map_title").join(
        oem_codes_df.alias("oem_codes_df"),
        (col("df_map_title.customer") == col("oem_codes_df.customer")) &
        (col("df_map_title.oem_code") == col("oem_codes_df.oem_code")),
        how="left",
    ).select("df_map_title.*", "oem_codes_df.oem_code_group")
    print("completed joining mapping tables".center(100, "!"))

    return location_dashboard_df, mapping_df, final_mapping_df


# ---------------------------------------------------------------------------
# Metric computation functions
# ---------------------------------------------------------------------------

def get_oss_today_product_count(today_data_df):
    return today_data_df.where(col("availabilty_flag") == 0).select("product_code").distinct().count()


def get_oss_produst_today(today_data_df):
    oss = today_data_df.where(col("availabilty_flag") == 0).groupBy("oem_code", "platform", "city").agg(
        avg("availabilty_flag").alias("oss_today_availability_percentage")
    )
    return oss.where(col("oss_today_availability_percentage") <= 40)


def get_overall_availability_percentage_df(main_df):
    return main_df.select("customer", "availabilty_flag").groupBy("customer").agg(
        round(avg("availabilty_flag"), 3).alias("overall_availability_percentage")
    )


def get_own_sku_availability_df(main_df):
    return main_df.where(col("brand_type") == "Own").groupBy("oem_code").agg(
        round(avg("availabilty_flag"), 3).alias("own_sku_availability_percentage")
    )


def get_availability_by_sku_overtime_df(main_df):
    df = (
        main_df.groupBy("oem_code", "inserted_date")
        .agg(round(avg("availabilty_flag"), 3).alias("availability_by_sku_overtime_percentage"))
        .orderBy("oem_code", "inserted_date")
        .withColumn("inserted_date", date_format(col("inserted_date"), "yyyy-MM-dd"))
    )
    records = [r.asDict(recursive=True) for r in df.toLocalIterator()]
    return nest_availability_sku_over_time(records)


def nest_availability_sku_over_time(records):
    """Turn flat rows into {oem_code: [{"inserted_date": "...", "value": ...}, ...]}."""
    nested = {}
    for r in records:
        oem = r.get("oem_code") or ""
        nested.setdefault(oem, []).append({
            "inserted_date": r["inserted_date"],
            "value": r["availability_by_sku_overtime_percentage"],
        })
    return nested


def get_own_sku_platform_wise_df(main_df):
    return (
        main_df.where(col("brand_type") == "Own")
        .groupBy("oem_code", "platform")
        .agg(round(avg("availabilty_flag"), 3).alias("own_sku_platform_availability_percentage"))
        .orderBy("oem_code", "platform")
    )


def get_own_sku_brand_type_wise_df(main_df):
    return (
        main_df.where(col("brand_type") == "Own")
        .groupBy("oem_code", "category")
        .agg(round(avg("availabilty_flag"), 3).alias("own_sku_category_availability_percentage"))
    )


def get_competitor_sku_availability_df(main_df):
    all_data_df = main_df.select("brand", "platform", "availabilty_flag", "brand_type", "oem_code", "product_code")
    competitor_df = all_data_df.where(lower(col("brand_type")) == "competition")

    if not competitor_df.take(1):
        return spark.createDataFrame([], competitor_df.schema)

    competitor_sku_availability_df = competitor_df.groupBy("brand", "platform").agg(
        round(avg("availabilty_flag"), 3).alias("competitor_sku_availability_percentage")
    )

    df_avg = (
        all_data_df.where(lower(col("brand_type")) == "competition")
        .groupBy("brand", "platform", "oem_code")
        .agg(avg("availabilty_flag").alias("avg_flag"))
    )
    w = Window.partitionBy("brand", "platform").orderBy(col("avg_flag").desc(), col("oem_code"))
    product_code_list_competitor = (
        df_avg.withColumn("rn", row_number().over(w))
        .filter(col("rn") == 1)
        .join(
            all_data_df.where(lower(col("brand_type")) == "competition")
            .select("brand", "platform", "oem_code", "product_code")
            .dropDuplicates(["brand", "platform", "oem_code"]),
            ["brand", "platform", "oem_code"],
            "left",
        )
        .select("brand", "platform", "oem_code", "product_code")
    )

    own_sku_df = (
        all_data_df.where(lower(col("brand_type")) == "own")
        .groupBy("platform")
        .agg(round(avg("availabilty_flag"), 3).alias("own_sku_availability_percentage"))
    )
    merged_df = (
        competitor_sku_availability_df.alias("A")
        .join(own_sku_df.alias("B"), on="platform", how="left")
        .select("A.*", "B.own_sku_availability_percentage")
        .withColumn("gap", round(col("competitor_sku_availability_percentage") - col("own_sku_availability_percentage"), 3))
        .join(product_code_list_competitor.alias("B"), on=["brand", "platform"], how="left")
        .select("brand", "platform", "competitor_sku_availability_percentage",
                "own_sku_availability_percentage", "gap", "oem_code", "B.product_code")
    )
    return merged_df


def get_dark_store_data(customer, basicecomm_data_df, location_dashboard_df, final_mapping_df):
    dispatcher_table = os.getenv("DB_TABLE_DISPATCHER")
    qry = (
        f"(select run_tag,run_id,customer,pincode,product_code,backend_platform as platform,city "
        f"from {dispatcher_table} "
        f"where inserted_date=CURDATE() and customer='{customer}' and flow_type='basicecomm') as data"
    )
    dispatcher_data_df = db.read_data_from_jdbc(qry)
    dispatcher_data_df = dispatcher_data_df.dropna(subset=["product_code"])
    dispatcher_data_df = dispatcher_data_df.dropDuplicates(
        subset=["run_tag", "customer", "product_code", "pincode", "city", "platform"]
    )
    dispatcher_data_df = dispatcher_data_df.drop("city")
    dispatcher_data_df = dispatcher_data_df.alias("A").join(
        location_dashboard_df.alias("B"),
        (lower(col("A.pincode")) == lower(col("B.pincode"))) & (col("A.customer") == col("B.customer")),
        "left",
    ).select("A.*", "B.city")

    basicecomm_run_id_list = [row["run_id"] for row in basicecomm_data_df.select("run_id").distinct().collect()]
    dark_gap_df = dispatcher_data_df.where(~col("run_id").isin(basicecomm_run_id_list)).select("run_id", "city")
    dark_store_count = dark_gap_df.select("run_id").distinct().count()
    dark_store_city_count = [row["city"] for row in dark_gap_df.select("city").distinct().collect()]

    final_mapping_df = final_mapping_df.dropna(subset=["oem_code"])
    dispatcher_data_df = dispatcher_data_df.alias("A").join(
        final_mapping_df.alias("B"),
        (col("A.customer") == col("B.customer")) & (col("A.product_code") == col("B.product_code")),
        "left",
    ).select("A.*", "B.brand", "B.brand_type", "B.sub_brand", "B.variant", "B.sku", "B.sku_unit",
             "B.core_sku", "B.category", "B.sub_category", "B.title_local", "B.oem_code", "B.oem_code_group")

    dispatcher_data_df = dispatcher_data_df.fillna("NA", subset=["oem_code"])
    city_oem_dark_store_df = dispatcher_data_df.groupBy("city", "oem_code").agg(
        count("run_id").alias("dark_store_count")
    )
    basicecomm_data_df = basicecomm_data_df.fillna("NA", subset=["oem_code"])
    basicecomm_listed_df = basicecomm_data_df.groupBy("city", "oem_code").agg(
        count("run_id").alias("listied_dark_store_count")
    )

    dark_store_data_df = (
        city_oem_dark_store_df.alias("A")
        .join(basicecomm_listed_df.alias("B"), on=["city", "oem_code"], how="left")
        .select("city", "oem_code", "dark_store_count", "listied_dark_store_count")
        .withColumn("unlistied_dark_store_count", col("dark_store_count") - col("listied_dark_store_count"))
        .withColumn("coverage", round(col("listied_dark_store_count") / col("dark_store_count"), 2))
        .drop("dark_store_count")
    )
    return dark_store_count, dark_store_city_count, dark_store_data_df


def get_availability_score(df):
    df = (
        df.select("inserted_date", "availabilty_flag")
        .groupBy("inserted_date")
        .agg(round(avg("availabilty_flag"), 3).alias("availability_score"))
        .orderBy("inserted_date")
        .withColumn("inserted_date", date_format(col("inserted_date"), "yyyy-MM-dd"))
    )
    return [r.asDict(recursive=True) for r in df.toLocalIterator()]


def upload_to_summary_database(DataFrame, tablename):
    summary_db_string = (
        f"mysql+mysqlconnector://{os.getenv('SUMMARY_DB_USERNAME')}:"
        f"{quote_plus(os.getenv('SUMMARY_DB_PASSWORD'))}:@"
        f"{os.getenv('SUMMARY_DB_HOST')}:{os.getenv('SUMMARY_DB_PORT')}/"
        f"{os.getenv('SUMMARY_DB_NAME')}"
    )
    summary_db_engine = create_engine(summary_db_string, pool_pre_ping=True)
    try:
        logger.info("SQL Uploading DataFrame to database", extra={"table": tablename, "row_count": len(DataFrame)})
        DataFrame.to_sql(con=summary_db_engine, name=tablename, if_exists="append", index=False, chunksize=10000)
        logger.info(f"SQL DataFrame uploaded to {tablename}")
    except Exception as e:
        logger.error("SQL Upload failed", exc_info=True)
        raise


# ---------------------------------------------------------------------------
# Main pipeline
# ---------------------------------------------------------------------------

def funct_main(customer):
    result_dict = {
        "inserted_date": [],
        "customer": [],
        "entity_type": [],
        "entity_summary_json": [],
        "day_filter": [],
    }

    print(f"Processing customer: {customer}")
    location_dashboard_df, _, final_mapping_df = get_all_mapping(customer)

    main_df = db.read_from_gcs(bucket_name, customer, num_of_days=180)
    main_df = main_df.select(
        "backend_inserted_date", "customer", "run_tag", "platform", "pincode", "availabilty", "product_code"
    )
    main_df = main_df.withColumnRenamed("backend_inserted_date", "inserted_date")
    main_df = main_df.withColumn("inserted_date", to_date(col("inserted_date")))
    main_df = main_df.withColumn("pincode", lower(col("pincode")))
    main_df = main_df.withColumn(
        "availabilty_flag",
        when((col("availabilty") == "In Stock") | (lower(col("availabilty")) == "in stock"), 100).otherwise(0),
    )
    main_df = main_df.dropna(subset=["availabilty"])
    print("main_df read done")

    main_df = main_df.alias("m").join(
        location_dashboard_df.alias("l"),
        (lower(col("m.pincode")) == lower(col("l.pincode"))) & (col("m.customer") == col("l.customer")),
        "left",
    ).select("m.*", "l.city")

    main_df = main_df.alias("A").join(
        final_mapping_df.alias("B"),
        (col("A.customer") == col("B.customer")) & (col("A.product_code") == col("B.product_code")),
        "left",
    ).select("A.*", "B.brand", "B.brand_type", "B.sub_brand", "B.variant", "B.sku", "B.sku_unit",
             "B.core_sku", "B.category", "B.sub_category", "B.title_local", "B.oem_code", "B.oem_code_group")
    print("main_df joined done")

    staging_table = os.getenv("DB_TABLE_STAGING")
    query = (
        f"(SELECT scraper_inserted_date as inserted_date,customer,run_tag,run_id,platform,pincode,"
        f"stock_status_en as stock_status_local,product_code "
        f"FROM {staging_table} "
        f"WHERE customer like '{customer}%' and scraper_inserted_date=curdate()) AS customer_data"
    )
    today_data_df = db.read_data_from_jdbc(query)
    today_data_df = today_data_df.withColumn(
        "availabilty_flag", when(lower(col("stock_status_local")) == "in stock", 100).otherwise(0)
    )
    today_data_df = today_data_df.alias("A").join(
        location_dashboard_df.alias("B"),
        (col("A.pincode") == col("B.pincode")) & (col("A.customer") == col("B.customer")),
        "left",
    ).select("A.*", "B.city")
    today_data_df = today_data_df.dropDuplicates(
        subset=["run_tag", "customer", "product_code", "pincode", "city", "platform"]
    )
    today_data_df = today_data_df.alias("A").join(
        final_mapping_df.alias("B"),
        (col("A.customer") == col("B.customer")) & (col("A.product_code") == col("B.product_code")),
        "left",
    ).select("A.*", "B.brand", "B.brand_type", "B.sub_brand", "B.variant", "B.sku", "B.sku_unit",
             "B.core_sku", "B.category", "B.sub_category", "B.title_local", "B.oem_code", "B.oem_code_group")

    oss_today_product_count = get_oss_today_product_count(today_data_df)
    yesterday_date = (datetime.now() - timedelta(days=1)).strftime("%Y-%m-%d")
    yesterday_date_data_df = main_df.where(col("inserted_date") == yesterday_date)
    yesterday_oss_product_count = get_oss_today_product_count(yesterday_date_data_df)
    oss_today_product_list = [r.asDict(recursive=True) for r in get_oss_produst_today(today_data_df).toLocalIterator()]

    dark_store_gap_count, dark_store_gap_city_list, dark_store_data_df = get_dark_store_data(
        customer, today_data_df, location_dashboard_df, final_mapping_df
    )
    dark_store_gap_list = [r.asDict(recursive=True) for r in dark_store_data_df.toLocalIterator()]
    availability_by_sku_overtime_df = get_availability_by_sku_overtime_df(main_df)

    print("Processing date ranges and entity types...")
    for dt in DATE_RANGE:
        start_date_1, end_date_1, start_date_2, end_date_2 = func_date_value(dt)
        last_dt_data = main_df.where(
            (col("inserted_date") >= start_date_1) & (col("inserted_date") <= end_date_1)
        )
        past_dt_data = main_df.where(
            (col("inserted_date") >= start_date_2) & (col("inserted_date") <= end_date_2)
        )

        for entity_type in ENTITY_TYPES:
            if entity_type == "Overall-Summary":
                t1 = time.time()
                key1 = "last_day" if dt == 0 else f"last_{dt}_days"
                key2 = "last_to_last_day" if dt == 0 else f"last_to_last_{dt}_days"
                if dt == 0:
                    last_val = get_overall_availability_percentage_df(today_data_df).select("overall_availability_percentage").collect()[0][0]
                    past_val = get_overall_availability_percentage_df(yesterday_date_data_df).select("overall_availability_percentage").collect()[0][0]
                else:
                    last_val = get_overall_availability_percentage_df(last_dt_data).select("overall_availability_percentage").collect()[0][0]
                    past_val = get_overall_availability_percentage_df(past_dt_data).select("overall_availability_percentage").collect()[0][0]

                print(f"Overall-Summary computed in {time.time() - t1:.2f}s")
                result_dict["inserted_date"].append(datetime.now().strftime("%Y-%m-%d"))
                result_dict["customer"].append(customer)
                result_dict["entity_type"].append("Overall-Summary")
                result_dict["entity_summary_json"].append({
                    "overall_availability": {key1: last_val, key2: past_val},
                    "oss_products_today": {key1: oss_today_product_count, key2: yesterday_oss_product_count},
                    "dark_store": {"data": dark_store_gap_count, "city": dark_store_gap_city_list},
                })
                result_dict["day_filter"].append(str(dt))

            elif entity_type == "Own-SKU-Availability":
                data = (
                    [r.asDict(recursive=True) for r in get_own_sku_platform_wise_df(last_dt_data).toLocalIterator()]
                    if dt != 0 else {}
                )
                result_dict["inserted_date"].append(datetime.now().strftime("%Y-%m-%d"))
                result_dict["customer"].append(customer)
                result_dict["entity_type"].append("Own-SKU-Availability")
                result_dict["entity_summary_json"].append(data)
                result_dict["day_filter"].append(str(dt))

            elif entity_type == "Availabilityby-SKU-Overtime":
                if dt == 90:
                    result_dict["inserted_date"].append(datetime.now().strftime("%Y-%m-%d"))
                    result_dict["customer"].append(customer)
                    result_dict["entity_type"].append("Availabilityby-SKU-Overtime")
                    result_dict["entity_summary_json"].append(availability_by_sku_overtime_df)
                    result_dict["day_filter"].append(str(dt))

            elif entity_type == "OOS-Products-Today":
                if dt == 0:
                    result_dict["inserted_date"].append(datetime.now().strftime("%Y-%m-%d"))
                    result_dict["customer"].append(customer)
                    result_dict["entity_type"].append("OOS-Products-Today")
                    result_dict["entity_summary_json"].append(oss_today_product_list)
                    result_dict["day_filter"].append(str(dt))

            elif entity_type == "Darkstore-Listing-Gaps":
                if dt == 0:
                    result_dict["inserted_date"].append(datetime.now().strftime("%Y-%m-%d"))
                    result_dict["customer"].append(customer)
                    result_dict["entity_type"].append("Darkstore-Listing-Gaps")
                    result_dict["entity_summary_json"].append(dark_store_gap_list)
                    result_dict["day_filter"].append(str(dt))

            elif entity_type == "Competition-Availability":
                if dt != 0:
                    data = [r.asDict(recursive=True) for r in get_competitor_sku_availability_df(last_dt_data).toLocalIterator()]
                    result_dict["inserted_date"].append(datetime.now().strftime("%Y-%m-%d"))
                    result_dict["customer"].append(customer)
                    result_dict["entity_type"].append("Competition-Availability")
                    result_dict["entity_summary_json"].append(data)
                    result_dict["day_filter"].append(str(dt))

            elif entity_type == "Availability-Score":
                if dt != 0:
                    data = get_availability_score(last_dt_data)
                    result_dict["inserted_date"].append(datetime.now().strftime("%Y-%m-%d"))
                    result_dict["customer"].append(customer)
                    result_dict["entity_type"].append("Availability-Score")
                    result_dict["entity_summary_json"].append(data)
                    result_dict["day_filter"].append(str(dt))

            elif entity_type in ("Competition-OOS", "Stock-out-Forecast"):
                pass  # On-hold: requires additional data integration

    df_response = pd.DataFrame(result_dict)
    upload_to_summary_database(df_response, tablename=os.getenv("DB_TABLE_SUMMARY"))
    print(f"Done: {customer}")


if __name__ == "__main__":
    t_start = time.time()
    for customer in customer_list:
        funct_main(customer)
    print(f"Total pipeline time: {time.time() - t_start:.2f}s")
