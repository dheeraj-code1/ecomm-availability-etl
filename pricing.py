__author__ = "Dheeraj & Prem"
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