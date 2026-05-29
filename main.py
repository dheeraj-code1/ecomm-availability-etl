__author__ = "Dheeraj"
__date__ = "2026-03-30"
__version__ = "1.0.0"
__description__ = "This script is used to generate a summary of the availability tool"

print("Starting the script")
import os
from dotenv import load_dotenv
load_dotenv()

from pyspark import SparkConf
from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.window import Window
from datetime import datetime,timedelta,date
import csv
from helper import *
import pandas as pd
import time

spark = SparkSession.builder \
    .appName('availability-tool-summary') \
    .config("spark.ui.port", "4040") \
    .config("spark.driver.bindAddress", "0.0.0.0") \
    .config("spark.driver.host", "localhost") \
    .config("spark.jars","/opt/spark/jars/mysql-connector-j-8.3.0.jar,/opt/spark/jars/gcs-connector-hadoop3-latest.jar") \
    .getOrCreate()
    


spark._jsc.hadoopConfiguration().set("fs.gs.impl", "com.google.cloud.hadoop.fs.gcs.GoogleHadoopFileSystem")
spark._jsc.hadoopConfiguration().set("fs.AbstractFileSystem.gs.impl", "com.google.cloud.hadoop.fs.gcs.GoogleHadoopFS")
spark._jsc.hadoopConfiguration().set("google.cloud.auth.service.account.enable", "true")
spark._jsc.hadoopConfiguration().set("google.cloud.auth.service.account.json.keyfile", os.getenv("GCS_KEY_FILE"))

spark.conf.set("spark.sql.legacy.parquet.nanosAsLong", "true")
bucket_name = os.getenv("GCS_BUCKET_NAME")

entity_types=["Availabilityby-SKU-Overtime","Availability-Score","Competition-Availability","Competition-OOS","Darkstore-Listing-Gaps","OOS-Products-Today","Overall-Summary","Own-SKU-Availability","Stock-out-Forecast"]


def get_all_mapping(customer):
    customer = customer.lower()
    print(" reading mapping tables ".center(100,"!"))
    oem_codes_df = spark.read.parquet(f"gs://{bucket_name}/ecomm-mappping/config_customer_oem_codes/config_customer_oem_codes.parquet").filter(lower(col("customer")) == customer)
    location_dashboard_df = spark.read.parquet(f"gs://{bucket_name}/ecomm-mappping/config_customer_location_dashboard/config_customer_location_dashboard.parquet").filter(lower(col("customer")) == customer)
    mapping_df = spark.read.parquet(f"gs://{bucket_name}/ecomm-mappping/config_customer_mapping/config_customer_mapping.parquet").filter(lower(col("customer")) == customer)
    title_mapping_df = spark.read.parquet(f"gs://{bucket_name}/ecomm-mappping/config_title_mapping_table/config_title_mapping_table.parquet")
    # oem_codes_df = spark.read.parquet("oem_codes_df.parquet")
    # location_dashboard_df = spark.read.parquet("location_dashboard_df.parquet")
    # mapping_df = spark.read.parquet("mapping_df.parquet")
    # title_mapping_df = spark.read.parquet("title_mapping_df.parquet")
    print("completed reading mapping tables".center(100,"!"))



    # !!!!!!!!!!!!!!!!!!!!!!!!!!!!!! MAKING FINAL MAPPING TABLE !!!!!!!!!!!!!!!!!!!!!!!!!!!!!!
    location_dashboard_df = location_dashboard_df.select("customer","pincode","city")
    mapping_df = mapping_df.select("customer", "product_code", "brand", "brand_type", "sub_brand", "variant","sku", "sku_unit", "core_sku", "oem_code", "category", "sub_category")
    title_mapping_df = title_mapping_df.select("product_code", "title_local")
    oem_codes_df = oem_codes_df.select("customer", "oem_code", "oem_code_group")
    oem_codes_df = oem_codes_df.fillna("NA_TEST", subset=["oem_code"])
    mapping_df = mapping_df.fillna("NA_TEST", subset=["oem_code"])

    oem_codes_df = oem_codes_df.dropDuplicates(subset=['customer', 'oem_code'])

    oem_codes_df.dropDuplicates(subset=['customer', 'oem_code'])


    print("joining mapping tables".center(100,"!"))
    df_map_title = mapping_df.alias("mapping_df").join(title_mapping_df.alias("title_mapping_df"), (col("mapping_df.product_code") == col("title_mapping_df.product_code")), how='left').select("mapping_df.*", "title_mapping_df.title_local")
    final_mapping_df = df_map_title.alias("df_map_title").join(oem_codes_df.alias("oem_codes_df"), ((col("df_map_title.customer") == col("oem_codes_df.customer")) & (col("df_map_title.oem_code") == col("oem_codes_df.oem_code"))), how='left').select("df_map_title.*","oem_codes_df.oem_code_group")
    print("completed joining mapping tables".center(100,"!"))

    oem_codes_df.toPandas().to_csv("oem_codes_df.csv")
    location_dashboard_df.toPandas().to_csv("location_dashboard_df.csv")
    mapping_df.toPandas().to_csv("mapping_df.csv")
    title_mapping_df.toPandas().to_csv("title_mapping_df.csv")
    final_mapping_df.toPandas().to_csv("final_mapping_df.csv")


    return location_dashboard_df,mapping_df,final_mapping_df




def get_oss_today_product_count(today_data_df):    
    oss_today_product_count = today_data_df.where(col("availabilty_flag") == 0).select("product_code").distinct().count()
    return oss_today_product_count 

def get_oss_produst_today(today_data_df):
    oss_products_today = today_data_df.where(col("availabilty_flag") == 0).groupBy("oem_code","platform","city").agg(avg("availabilty_flag").alias("oss_today_availability_percentage"))
    oss_products_today_list = oss_products_today.where(col("oss_today_availability_percentage") <= 40 )
    return oss_products_today_list

def get_overall_availability_percentage_df(main_df):
    return main_df.select("customer", "availabilty_flag").groupBy("customer").agg(round(avg("availabilty_flag"),3).alias("overall_availability_percentage"))
    
    # overall_availability_percentage_df = main_df.groupBy("customer").agg(round(avg("availabilty_flag"),3).alias("overall_availability_percentage"))
    # return overall_availability_percentage_df

def get_own_sku_availability_df(main_df):
    own_sku_availability_df = main_df.where(col("brand_type") == "Own").groupBy("oem_code").agg(round(avg("availabilty_flag"),3).alias("own_sku_availability_percentage"))
    return own_sku_availability_df

def get_availability_by_sku_overtime_df(main_df):
    availability_by_sku_overtime_df = main_df.groupBy("oem_code", "inserted_date").agg(round(avg("availabilty_flag"),3).alias("availability_by_sku_overtime_percentage")).orderBy("oem_code","inserted_date").withColumn("inserted_date", date_format(col("inserted_date"), "yyyy-MM-dd"))
    availability_by_sku_overtime_df = [r.asDict(recursive=True) for r in availability_by_sku_overtime_df.toLocalIterator()]
    availability_by_sku_overtime = nest_availability_sku_over_time(availability_by_sku_overtime_df)
    return availability_by_sku_overtime

def nest_availability_sku_over_time(records):
    """Turn flat rows into {oem_code: [{"inserted_date": "...", "value": ...}, ...]}."""
    nested = {}
    for r in records:
        oem = r.get("oem_code")
        if oem is None:
            oem = ""
        nested.setdefault(oem, []).append({
            "inserted_date": r["inserted_date"],
            "value": r["availability_by_sku_overtime_percentage"],
        })
    return nested

def get_own_sku_platform_wise_df(main_df):
    own_sku_platform_wise_df = main_df.where(col("brand_type") == "Own").groupBy("oem_code","platform").agg(round(avg("availabilty_flag"),3).alias("own_sku_platform_availability_percentage")).orderBy("oem_code","platform")
    return own_sku_platform_wise_df

def get_own_sku_brand_type_wise_df(main_df):
    own_sku_category_wise_df = main_df.where(col("brand_type") == "Own").groupBy("oem_code","category").agg(round(avg("availabilty_flag"),3).alias("own_sku_category_availability_percentage"))
    return own_sku_category_wise_df

def get_competitor_sku_availability_df(main_df):
    all_data_df = main_df.select("brand","platform","availabilty_flag","brand_type","oem_code","product_code")
    # all_data_df.show()
    competitor_sku_availability_df = all_data_df.where(lower(col("brand_type")) == "competition")
    # competitor_sku_availability_df.show()

    print("here1")
    if not competitor_sku_availability_df.take(1): 
        return spark.createDataFrame([], competitor_sku_availability_df.schema)
    print("here2")
    competitor_sku_availability_df = competitor_sku_availability_df.groupBy("brand","platform").agg(round(avg("availabilty_flag"),3).alias("competitor_sku_availability_percentage"))

    
    
    df_avg = all_data_df.where(lower(col("brand_type"))=="competition").groupBy("brand","platform","oem_code").agg(avg("availabilty_flag").alias("avg_flag"))
    w = Window.partitionBy("brand","platform").orderBy(col("avg_flag").desc(), col("oem_code"))
    product_code_list_competitor = df_avg.withColumn("rn", row_number().over(w)).filter(col("rn")==1).join(all_data_df.where(lower(col("brand_type"))=="competition").select("brand","platform","oem_code","product_code").dropDuplicates(["brand","platform","oem_code"]), ["brand","platform","oem_code"], "left").select("brand","platform","oem_code","product_code")
    own_sku_availability_df = all_data_df.where(lower(col("brand_type"))=="own").groupBy("platform").agg(round(avg("availabilty_flag"),3).alias("own_sku_availability_percentage"))
    merged_df = competitor_sku_availability_df.alias("A").join(own_sku_availability_df.alias("B"), on="platform", how="left").select("A.*","B.own_sku_availability_percentage")
    merged_df = merged_df.withColumn("gap", round(col("competitor_sku_availability_percentage") - col("own_sku_availability_percentage"),3))
    merged_df = merged_df.join(product_code_list_competitor.alias("B"), on=["brand","platform"], how="left").select("brand","platform","competitor_sku_availability_percentage","own_sku_availability_percentage","gap","oem_code","B.product_code")
    return merged_df


def get_dark_store_data(customer,basicecomm_data_df,location_dashboard_df,final_mapping_df):
    dispatcher_table = os.getenv("DB_TABLE_DISPATCHER")
    qry = f"(select run_tag,run_id,customer,pincode,product_code,backend_platform as platform,city from {dispatcher_table} where inserted_date=CURDATE() and customer='{customer}' and flow_type='basicecomm') as data"
    # print("qry ==> ",qry)
    dispatcher_data_df = db.read_data_from_jdbc(qry)
    # print("dispatcher_data_df count ==> ",dispatcher_data_df.columns)

    dispatcher_data_df = dispatcher_data_df.dropna(subset=['product_code'])
    dispatcher_data_df = dispatcher_data_df.dropDuplicates(subset=['run_tag','customer','product_code','pincode','city','platform'])
    dispatcher_data_df = dispatcher_data_df.drop('city')
    
    # print("dispatcher_data_df count ==> ",dispatcher_data_df.count())
    dispatcher_data_df = dispatcher_data_df.alias("A").join(location_dashboard_df.alias("B"), ((lower(col("A.pincode")) == lower(col("B.pincode"))) & (col("A.customer") == col("B.customer"))), "left").select("A.*", "B.city")
    
    # print("dispatcher_data_df city mapped ==> ",dispatcher_data_df.count())
    
    basicecomm_run_id_list = [row["run_id"] for row in basicecomm_data_df.select("run_id").distinct().collect()]
    dark_gap_df = dispatcher_data_df.where(~col("run_id").isin(basicecomm_run_id_list)).select("run_id","city")
    

    dark_store_count = dark_gap_df.select("run_id").distinct().count()
    # print("dark_gap_df ==> ",dark_store_count)
    dark_store_city_count = [row["city"] for row in dark_gap_df.select("city").distinct().collect()]
    # print("dark_store_city_count ==> ",dark_store_city_count)

    final_mapping_df = final_mapping_df.dropna(subset=["oem_code"])
    dispatcher_data_df = dispatcher_data_df.alias("A").join(final_mapping_df.alias("B"), ((col("A.customer") == col("B.customer")) & (col("A.product_code") == col("B.product_code"))), "left").select("A.*", "B.brand", "B.brand_type", "B.sub_brand", "B.variant", "B.sku", "B.sku_unit", "B.core_sku", "B.category", "B.sub_category", "B.title_local","B.oem_code","B.oem_code_group")
    
    # print("dispatcher_data_df final mapping ==> ",dispatcher_data_df.count())
    dispatcher_data_df = dispatcher_data_df.fillna("NA",subset=["oem_code"])
    # dispatcher_data_df.toPandas().to_csv("dispatcher_data_df_final_mapping.csv")
    city_oem_code_dark_store_df = dispatcher_data_df.groupBy("city","oem_code").agg(count("run_id").alias("dark_store_count"))
    
    basicecomm_data_df = basicecomm_data_df.fillna("NA",subset=["oem_code"])
    basicecomm_listied_dark_store_df = basicecomm_data_df.groupBy("city","oem_code").agg(count("run_id").alias("listied_dark_store_count"))
    
    
    
    dark_store_data_df = city_oem_code_dark_store_df.alias("A").join(basicecomm_listied_dark_store_df.alias("B"), on=["city","oem_code"], how="left").select("city","oem_code","dark_store_count","listied_dark_store_count")
    dark_store_data_df.dropna(subset=["dark_store_count","listied_dark_store_count"])
    dark_store_data_df=dark_store_data_df.withColumn("unlistied_dark_store_count",col('dark_store_count') - col('listied_dark_store_count'))
    dark_store_data_df=dark_store_data_df.withColumn("coverage",round(col('listied_dark_store_count') / col('dark_store_count'),2) )
    dark_store_data_df = dark_store_data_df.drop("dark_store_count")
    
    return dark_store_count,dark_store_city_count,dark_store_data_df


def get_availability_score(df):
    df = df.select("inserted_date","availabilty_flag")
    df = df.groupBy("inserted_date").agg(round(avg("availabilty_flag"),3).alias("availability_score")).orderBy("inserted_date").withColumn("inserted_date", date_format(col("inserted_date"), "yyyy-MM-dd"))
    df.show()
    df = [r.asDict(recursive=True) for r in df.toLocalIterator()]
    return df

def get_ad_budget_wasted():
    return 23.5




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
        DataFrame.to_sql(con=summary_db_engine, name=tablename, if_exists='append', index=False, chunksize=10000)
        logger.info(f"SQL DataFrame uploaded to {tablename}")
    except Exception as e:
        logger.error("SQL Upload failed", exc_info=True)
        raise


# Load customer list from environment variable (comma-separated)
# e.g.  CUSTOMER_LIST=brand-a,brand-b,brand-c  in your .env file
customer_list = [c.strip() for c in os.getenv("CUSTOMER_LIST", "").split(",") if c.strip()]

dfs = []

result_dict = {
    "inserted_date": [],
    "customer": [],
    "entity_type": [],
    "entity_summary_json": [],
    "day_filter": [],
}

entity_types=["Overall-Summary","Own-SKU-Availability","Availabilityby-SKU-Overtime","Competition-OOS","Competition-Availability","OOS-Products-Today","Darkstore-Listing-Gaps","Availability-Score"]
entity_types = ["Availability-Score"]

DATE_RANGE=[0,7,30,90]
# DATE_RANGE=[7]
db=DataHandler(spark=spark)

def funct_main(customer):
    print("customer ==> ",customer)
    location_dashboard_df,_,final_mapping_df = get_all_mapping(customer)
    main_df = db.read_from_gcs(bucket_name,customer,num_of_days=180)
    main_df.toPandas().to_csv("main_df.csv")
    print(main_df.rdd.getNumPartitions())
    # exit()
    main_df = main_df.select("backend_inserted_date","customer","run_tag","platform","pincode","availabilty","product_code")
    main_df = main_df.withColumnRenamed("backend_inserted_date", "inserted_date") 


    main_df = main_df.withColumn("inserted_date",to_date(col("inserted_date")))
    main_df = main_df.withColumn("pincode",lower(col("pincode")))
    main_df = main_df.withColumn("availabilty_flag", when((col("availabilty") == "In Stock") | (lower(col("availabilty")) == "in stock"), 100).otherwise(0))
    main_df = main_df.dropna(subset=["availabilty"])


    print("main_df read done")

    main_df = main_df.alias("m").join(location_dashboard_df.alias("l"), ((lower(col("m.pincode")) == lower(col("l.pincode"))) & (col("m.customer") == col("l.customer"))), "left").select("m.*", "l.city")
    main_df = main_df.alias("A").join(final_mapping_df.alias("B"), ((col("A.customer") == col("B.customer")) & (col("A.product_code") == col("B.product_code"))), "left").select("A.*", "B.brand", "B.brand_type", "B.sub_brand", "B.variant", "B.sku", "B.sku_unit", "B.core_sku", "B.category", "B.sub_category", "B.title_local","B.oem_code","B.oem_code_group")
    
    main_df.toPandas().to_csv("main_mapped_df.csv")
    print("main_df joined done")

    staging_table = os.getenv("DB_TABLE_STAGING")
    query = f"(SELECT scraper_inserted_date as inserted_date,customer,run_tag,run_id,platform,pincode,stock_status_en as stock_status_local,product_code  FROM {staging_table} WHERE customer like '{customer}%' and scraper_inserted_date=curdate() ) AS customer_data"
    
    today_data_df = db.read_data_from_jdbc(query)
    today_data_df.toPandas().to_csv("today_data_df.csv")
    exit()
    today_data_df=today_data_df.withColumn("availabilty_flag",when(lower(col("stock_status_local"))=="in stock",100).otherwise(0))

    today_data_df = today_data_df.alias("A").join(location_dashboard_df.alias("B"), ((col("A.pincode") == col("B.pincode")) & (col("A.customer") == col("B.customer"))), "left").select("A.*", "B.city")
    today_data_df = today_data_df.dropDuplicates(subset=['run_tag','customer','product_code','pincode','city','platform'])
    
    today_data_df = today_data_df.alias("A").join(final_mapping_df.alias("B"),((col("A.customer") == col("B.customer")) & (col("A.product_code") == col("B.product_code"))), "left").select("A.*", "B.brand", "B.brand_type", "B.sub_brand", "B.variant", "B.sku", "B.sku_unit", "B.core_sku", "B.category", "B.sub_category", "B.title_local","B.oem_code","B.oem_code_group")

    
    oss_today_product_count = get_oss_today_product_count(today_data_df)
    yesterday_date = (datetime.now() - timedelta(days=1)).strftime("%Y-%m-%d")
    yesterday_date_data_df = main_df.where(col("inserted_date") == yesterday_date)

    yesterday_oss_product_count = get_oss_today_product_count(yesterday_date_data_df)
    oss_today_product_list = [r.asDict(recursive=True) for r in get_oss_produst_today(today_data_df).toLocalIterator()]

    dark_store_gap_count,dark_store_gap_city_list,dark_store_data_df = get_dark_store_data(customer,today_data_df,location_dashboard_df,final_mapping_df)
    dark_store_gap_list = [r.asDict(recursive=True) for r in dark_store_data_df.toLocalIterator()]
    availability_by_sku_overtime_df = get_availability_by_sku_overtime_df(main_df)
    ad_budget_wasted = get_ad_budget_wasted()
    print("now in loop part")
    for dt in DATE_RANGE:
        start_date_1,end_date_1,start_date_2,end_date_2 = func_date_value(dt)
        print(start_date_1,end_date_1,start_date_2,end_date_2)
        last_dt_data = main_df.where((col("inserted_date") >= start_date_1) & (col("inserted_date") <= end_date_1))
        past_dt_data = main_df.where((col("inserted_date") >= start_date_2) & (col("inserted_date") <= end_date_2))
        
        for entity_type in entity_types:
            if entity_type == "Overall-Summary":
                print("Overall-Summary")
                key1 = f"last_{dt}_days"
                key2 = f"last_to_last_{dt}_days"
                last_overall_availability_percentage_df = None
                past_overall_availability_percentage_df = None
                t1 = time.time()
                if dt==0:
                    key1 = f"last_day"
                    key2 = f"last_to_last_day"


                    last_overall_availability_percentage_df = get_overall_availability_percentage_df(today_data_df).select("overall_availability_percentage").collect()[0][0]
                    past_overall_availability_percentage_df = get_overall_availability_percentage_df(yesterday_date_data_df).select("overall_availability_percentage").collect()[0][0]
                else:
                    last_overall_availability_percentage_df = get_overall_availability_percentage_df(last_dt_data).select("overall_availability_percentage").collect()[0][0]
                    past_overall_availability_percentage_df = get_overall_availability_percentage_df(past_dt_data).select("overall_availability_percentage").collect()[0][0]

                t2 = time.time()
                print("time taken",t2-t1)
                result_dict["inserted_date"].append(datetime.now().strftime("%Y-%m-%d"))
                result_dict["customer"].append(customer)
                result_dict["entity_type"].append("Overall-Summary")

                result_dict["entity_summary_json"].append({
                                                            "overall_availability":{key1:last_overall_availability_percentage_df,key2:past_overall_availability_percentage_df}, 
                                                            "oss_products_today":{key1:oss_today_product_count,key2:yesterday_oss_product_count},
                                                            "dark_store":{"data":dark_store_gap_count,"city":dark_store_gap_city_list},
                                                            "ad_budget_wasted":ad_budget_wasted
                                                        })
                result_dict["day_filter"].append(str(dt))

                continue
            
            elif entity_type == "Own-SKU-Availability":
                print("Own-SKU-Availability")           
                data = {}
                # if dt == 0:
                #     pass
                if dt != 0:
                    data = [r.asDict(recursive=True) for r in get_own_sku_platform_wise_df(last_dt_data).toLocalIterator()]
                
                result_dict["inserted_date"].append(datetime.now().strftime("%Y-%m-%d"))
                result_dict["customer"].append(customer)
                result_dict["entity_type"].append("Own-SKU-Availability")
                result_dict["entity_summary_json"].append(data)
                result_dict["day_filter"].append(str(dt))
            
            elif entity_type == "Availabilityby-SKU-Overtime":
                print("Availabilityby-SKU-Overtime")
            # only saving for 90 days; in API first group all by based on oem_code then sort by inserted_date and return as per requirement
                if dt == 90:
                    result_dict["inserted_date"].append(datetime.now().strftime("%Y-%m-%d"))
                    result_dict["customer"].append(customer)
                    result_dict["entity_type"].append("Availabilityby-SKU-Overtime")
                    result_dict["entity_summary_json"].append(availability_by_sku_overtime_df)
                    result_dict["day_filter"].append(str(dt))
            
            elif entity_type == "OOS-Products-Today":
                print("OOS-Products-Today")
                if dt == 0:
                    result_dict["inserted_date"].append(datetime.now().strftime("%Y-%m-%d"))
                    result_dict["customer"].append(customer)
                    result_dict["entity_type"].append("OOS-Products-Today")
                    result_dict["entity_summary_json"].append(oss_today_product_list)
                    result_dict["day_filter"].append(str(dt))
            
            elif entity_type == "Darkstore-Listing-Gaps":
                print("Darkstore-Listing-Gaps")
                # NOTE: Implement get_dark_store_gap_list function to get the dark store gap list
                if dt == 0:
                    result_dict["inserted_date"].append(datetime.now().strftime("%Y-%m-%d"))
                    result_dict["customer"].append(customer)
                    result_dict["entity_type"].append("Darkstore-Listing-Gaps")
                    result_dict["entity_summary_json"].append(dark_store_gap_list)
                    result_dict["day_filter"].append(str(dt))
            
            elif entity_type == "Competition-Availability":
               print("Competition-Availability")
               if dt == 0:
                   pass
               else:
                   data = [r.asDict(recursive=True) for r in get_competitor_sku_availability_df(last_dt_data).toLocalIterator()]
                   result_dict["inserted_date"].append(datetime.now().strftime("%Y-%m-%d"))
                   result_dict["customer"].append(customer)
                   result_dict["entity_type"].append("Competition-Availability")
                   result_dict["entity_summary_json"].append(data)
                   result_dict["day_filter"].append(str(dt))
            
            elif entity_type == "Availability-Score":
                print("Availability-Score")
                if dt == 0:
                    pass
                else:
                    data =  get_availability_score(last_dt_data)
                    result_dict["inserted_date"].append(datetime.now().strftime("%Y-%m-%d"))
                    result_dict["customer"].append(customer)
                    result_dict["entity_type"].append("Availability-Score")
                    result_dict["entity_summary_json"].append(data)
                    result_dict["day_filter"].append(str(dt))


            elif entity_type == "Competition-OOS":
                # Connection with UAM data: HOLD for now
                pass
            elif entity_type == "Stock-out-Forecast":
                # NOTE: ON-HOLD FOR NOW
                pass
                    
    

    df_response = pd.DataFrame(result_dict)
    df_response.to_csv(f"final_response_{customer}.csv", index=False)
    # data_load("v1_insight_availability_table",df_response,"shelfwise_analytics")
    # upload_to_summary_database(df_response, tablename="v1_insight_availability_table")

t1 = time.time()    


funct_main("vg-fans")

t2 = time.time()
print(t2-t1)
            
            
        
        
        
        
    
    
    







    
    

# for customer in customer_list[:5]:
#     main_df = read_from_gcs(spark,bucket_name,customer)
    
#     print("main_df columns ==> ",main_df.columns)
#     main_df = main_df.alias("m").join(location_dashboard_df.alias("l"), ((lower(col("m.pincode")) == lower(col("l.pincode"))) & (col("m.customer") == col("l.customer"))), "left").select("m.*", "l.city")
#     # print("main_df count after joining location_dashboard_df ==> ",main_df.count())

#     print(final_mapping_df.columns)
#     main_df = main_df.alias("A").join(final_mapping_df.alias("B"), ((col("A.customer") == col("B.customer")) & (col("A.product_code") == col("B.product_code"))), "left").select("A.*", "B.brand", "B.brand_type", "B.sub_brand", "B.variant", "B.sku", "B.sku_unit", "B.core_sku", "B.category", "B.sub_category", "B.title_local","B.oem_code","B.oem_code_group")
#     # print("main_df count after joining mapping tables ==> ",main_df.count())
    
#     query = f"(SELECT scraper_inserted_date as inserted_date,customer,run_tag,run_id,platform,pincode,stock_status_local,product_code  FROM {os.getenv('DB_TABLE_STAGING')} WHERE customer like '{customer}%' and scraper_inserted_date=curdate() ) AS customer_data"
    
#     today_data_df = read_data_from_sql(spark,query)
#     today_data_df=today_data_df.withColumn("availabilty_flag",when(col("stock_status_local").isin(["In Stock","in stock"]),100).otherwise(0))
#     # print("today_data_df count ==> ",today_data_df.count())

#     today_data_df = today_data_df.alias("A").join(location_dashboard_df.alias("B"), ((col("A.pincode") == col("B.pincode")) & (col("A.customer") == col("B.customer"))), "left").select("A.*", "B.city")
#     today_data_df = today_data_df.dropDuplicates(subset=['run_tag','customer','product_code','pincode','city','platform'])
    
#     today_data_df = today_data_df.alias("A").join(final_mapping_df.alias("B"),((col("A.customer") == col("B.customer")) & (col("A.product_code") == col("B.product_code"))), "left").select("A.*", "B.brand", "B.brand_type", "B.sub_brand", "B.variant", "B.sku", "B.sku_unit", "B.core_sku", "B.category", "B.sub_category", "B.title_local","B.oem_code","B.oem_code_group")
#     # print("today_data_df count after joining mapping tables ==> ",today_data_df.count())
    
#     get_dark_store_data(customer,today_data_df,location_dashboard_df,final_mapping_df)
    
    
    
#     time.sleep(100000)
#     oss_today_product_count = get_oss_today_product_count(today_data_df)
#     oss_produst_today = [r.asDict(recursive=True) for r in get_oss_produst_today(today_data_df).toLocalIterator()]
#     availability_by_sku_overtime = get_availability_by_sku_overtime_df(main_df)
    

#     print("RUNNING FOR CUSTOMER ==> ",customer)
#     final_response["cutomer"].append(customer)
#     final_response["oss_products_today_count"].append(oss_today_product_count)
#     final_response["oss_products_today_list"].append(oss_produst_today)
#     final_response["availability_sku_over_time"].append(availability_by_sku_overtime)

    

#     availability_last_past = {}
#     sku_platform_availability = {}
#     competitor_sku_availability = {}
#     for dt in DATE_RANGE:
#         start_date_1,end_date_1,start_date_2,end_date_2 = func_date_value(dt)
#         last_dt_data = main_df.where((col("inserted_date") >= start_date_1) & (col("inserted_date") <= end_date_1))
#         past_dt_data = main_df.where((col("inserted_date") >= start_date_2) & (col("inserted_date") <= end_date_2))


#         last_overall_availability_percentage_df = get_overall_availability_percentage_df(last_dt_data).select("overall_availability_percentage").collect()[0][0]
        
#         last_own_sku_platform_wise_df = [r.asDict(recursive=True) for r in get_own_sku_platform_wise_df(last_dt_data).toLocalIterator()]
#         past_overall_availability_percentage_df = get_overall_availability_percentage_df(past_dt_data).select("overall_availability_percentage").collect()[0][0]

#         availability_last_past[f"{dt}D"] = [last_overall_availability_percentage_df, past_overall_availability_percentage_df]
#         sku_platform_availability[f"{dt}D"] = last_own_sku_platform_wise_df
#         competitor_sku_availability[f"{dt}D"] = [r.asDict(recursive=True) for r in get_competitor_sku_availability_df(last_dt_data).toLocalIterator()]
#     final_response["overall_availability_last_past"].append(availability_last_past)
#     final_response["own_sku_platform_availability"].append(sku_platform_availability)
#     final_response["competitor_sku_availability_list"].append(competitor_sku_availability)
#     # df_response = pd.DataFrame([final_response])
#     # dfs.append(df_response)

# df_response = pd.DataFrame(final_response)
# df_response.to_csv("final_response.csv", index=False)



# spark.stop()


# oss_today_product_count = today_data_df.where(col("availabilty_flag") == 0).count().alias("oss_today_product_count")
# oss_produst_today = today_data_df.where(col("availabilty_flag") == 0).groupBy("oem_code","platform").agg(sum("availabilty_flag").alias("oss_today_availability_percentage"))


# overall_availability_percentage_df = main_df.groupBy("customer").agg(round(avg("availabilty_flag"),3).alias("overall_availability_percentage"))
# main_df = main_df.withColumn("sku_unit_sku", concat(col("sku"), col("sku_unit")))
# own_sku_availability_df = main_df.where(col("brand_type") == "Own").groupBy("sku_unit_sku").agg(round(avg("availabilty_flag"),3).alias("own_sku_availability_percentage"))
# availability_by_sku_overtime_df = main_df.groupBy("sku_unit_sku", "inserted_date").agg(round(avg("availabilty_flag"),3).alias("availability_by_sku_overtime_percentage"))
# own_sku_platform_wise_df = main_df.where(col("brand_type") == "Own").groupBy("sku_unit_sku","platform").agg(round(round(avg("availabilty_flag"),3),2).alias("own_sku_platform_availability_percentage"))






# val1 = overall_availability_percentage_df.withColumn("overall_availability_percentage", round(col("overall_availability_percentage"), 2))["overall_availability_percentage"]
# own_sku_availability_df.withColumn("own_sku_availability_percentage", round(col("own_sku_availability_percentage"), 2)).show()
# availability_by_sku_overtime_df.withColumn("availability_by_sku_overtime_percentage", round(col("availability_by_sku_overtime_percentage"), 2)).orderBy("sku_unit_sku","inserted_date").show()


# own_sku_platform_wise_df.show()
# competitior_own_sku_platform_wise_df = main_df.groupBy("brand","brand_type","platform").agg(round(round(avg("availabilty_flag"),3),2).alias("own_sku_platform_availability_percentage"))