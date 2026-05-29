import os
from datetime import datetime,timedelta,date
import pandas as pd
from sqlalchemy import create_engine,text
from pyspark.sql.functions import to_date,lower,when,col,avg,round,date_format,sum
import logging
import logging.handlers
from io import StringIO
from urllib.parse import quote_plus
from dotenv import load_dotenv

load_dotenv()

def func_date_value(delta_days):
    current_date = datetime.now() 
    end_date_1 = current_date - timedelta(days=1)
    start_date_1 = current_date - timedelta(days=delta_days)
    end_date_2 = start_date_1 - timedelta(days=1)
    start_date_2 = start_date_1 - timedelta(days=delta_days)

    return start_date_1.strftime("%Y-%m-%d"),end_date_1.strftime("%Y-%m-%d"),start_date_2.strftime("%Y-%m-%d"),end_date_2.strftime("%Y-%m-%d")


# !!!!!!!!!!!!!!!!!!!!!!!!!!!!!! READ FROM SQL !!!!!!!!!!!!!!!!!!!!!!!!!!!!!!
def read_data_from_sql(spark,query):
    jdbc_url = f"jdbc:mysql://{os.getenv('PROD_DB_HOST')}:{os.getenv('PROD_DB_PORT')}/{os.getenv('PROD_DB_NAME')}"
    connection_properties = {
        "user": os.getenv("PROD_DB_USERNAME"),
        "password": os.getenv("PROD_DB_PASSWORD"),
        "driver": "com.mysql.cj.jdbc.Driver"
    }

    return spark.read.jdbc(url=jdbc_url, table=query, properties=connection_properties)

# !!!!!!!!!!!!!!!!!!!!!!!!!!!!!! READ FROM GCS !!!!!!!!!!!!!!!!!!!!!!!!!!!!!!
def read_from_gcs(spark,bucket_name,customer):
    main_df = None
    path_list = []
    gcs_prefix = os.getenv("GCS_DATA_PREFIX")
    for day in range(1,181):
        backend_inserted_date = (datetime.now() - timedelta(days=day)).strftime("%Y-%m-%d")
        file_name = f"{gcs_prefix}/output_availability_tool_table/master_customer={customer.split('-')[0]}/customer={customer}/backend_inserted_date={backend_inserted_date}/output_availability_tool_table__{customer}__{backend_inserted_date}.parquet"
        file_path = f"gs://{bucket_name}/{file_name}"
        path_list.append(file_path)
        
    main_df = spark.read.parquet(*path_list)
    
    main_df = main_df.select("backend_inserted_date","customer","run_tag","platform","pincode","availabilty","product_code")
    main_df = main_df.withColumnRenamed("backend_inserted_date", "inserted_date") 


    main_df = main_df.withColumn("inserted_date",to_date(col("inserted_date")))
    main_df = main_df.withColumn("pincode",lower(col("pincode")))
    main_df = main_df.withColumn("availabilty_flag", when((col("availabilty") == "In Stock") | (lower(col("availabilty")) == "in stock"), 100).otherwise(0))

    return main_df



def setup_logger():
    logger = logging.getLogger("Staging_DatabaseHandler")
    logger.setLevel(logging.INFO)
    
    # Create a stream handler to capture log output in memory (StringIO)
    log_stream = StringIO()
    stream_handler = logging.StreamHandler(log_stream)
    formatter = logging.Formatter('%(asctime)s %(levelname)s %(message)s')
    stream_handler.setFormatter(formatter)
    logger.addHandler(stream_handler)
    
    logger.log_stream = log_stream
    
    return logger

logger = setup_logger()


class DataHandler:

    def __init__(self,spark):
        self.username = os.getenv("PROD_DB_USERNAME")
        self.password = os.getenv("PROD_DB_PASSWORD")
        self.host = os.getenv("PROD_DB_HOST")
        self.port = os.getenv("PROD_DB_PORT")
        self.dbname = os.getenv("PROD_DB_NAME")

        self.mysql_string = f"mysql+mysqlconnector://{self.username}:{self.password}@{self.host}:{self.port}/{self.dbname}"
        self.jdbc_url = f"jdbc:mysql://{self.host}:{self.port}/{self.dbname}"
        self.connection_properties = {
            "user": self.username,
            "password": self.password,
            "driver": "com.mysql.cj.jdbc.Driver"
        }
        self.bucket_name = os.getenv("GCS_LIVE_BUCKET_NAME")
        self.spark = spark

        self.summary_db_string = (
            f"mysql+mysqlconnector://{os.getenv('SUMMARY_DB_USERNAME')}:"
            f"{quote_plus(os.getenv('SUMMARY_DB_PASSWORD'))}:@"
            f"{os.getenv('SUMMARY_DB_HOST')}:{os.getenv('SUMMARY_DB_PORT')}/"
            f"{os.getenv('SUMMARY_DB_NAME')}"
        )
        self.summary_db_engine = create_engine(self.summary_db_string, pool_pre_ping=True)

    
    def read_data_from_sql(self,query,params=None):
        try:
            connection = self.sql_engine.connect()
            dataframe = pd.read_sql(query, connection, params=params)
            return dataframe
        except Exception as e:
            print("SQL Query execution failed")
        finally:
            connection.close()


    def read_data_from_jdbc(self,query):
        try:
            jdbc_url = self.jdbc_url
            connection_properties = self.connection_properties
            return self.spark.read.jdbc(url=jdbc_url, table=query, properties=connection_properties)
        except Exception as e:
            print("JDBC Query execution failed")


    def read_from_gcs(self,bucket_name,customer,num_of_days=10):
        main_df = None
        path_list = []
        gcs_prefix = os.getenv("GCS_DATA_PREFIX")
        for day in range(1,num_of_days+1):
            backend_inserted_date = (datetime.now() - timedelta(days=day)).strftime("%Y-%m-%d")
            file_name = f"{gcs_prefix}/output_availability_tool_table/master_customer={customer.split('-')[0]}/customer={customer}/backend_inserted_date={backend_inserted_date}/output_availability_tool_table__{customer}__{backend_inserted_date}.parquet"
            file_path = f"gs://{bucket_name}/{file_name}"
            path_list.append(file_path)
        
        try:
            main_df = self.spark.read.parquet(*path_list)
            
            return main_df
        except Exception as e:
            print("GCS Query execution failed")
    

    def update_table(self, query, params=None):
        """Update the database table with the given query."""
        try:
            connection = self.connect()
            logger.info("SQL Updating table", extra={"query": query, "params": params})
            connection.execute(query, params)
            connection.commit()
            logger.info("SQLTable update completed")
        except Exception as e:
            logger.error("SQL Table update failed", exc_info=True)
            raise
        finally:
            if connection:
                connection.close()
                logger.info("SQL Database connection closed")

            

    def upload_to_summary_database(self, DataFrame, tablename):
        try:
            logger.info("SQL Uploading DataFrame to database", extra={"table": tablename, "row_count": len(DataFrame)})
            DataFrame.to_sql(con=self.summary_db_engine, name=tablename, if_exists='append', index=False, chunksize=10000)
            logger.info(f"SQL DataFrame uploaded to {tablename}")
        except Exception as e:
            logger.error("SQL Upload failed", exc_info=True)
            raise