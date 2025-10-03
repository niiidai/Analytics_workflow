import yaml
import os
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, explode, from_json, window
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, TimestampType, MapType, ArrayType

class DataProcessor:
    def __init__(self, config_path='config/config.yaml'):
        # Load configuration
        with open(config_path, 'r') as file:
            self.config = yaml.safe_load(file)
        
        # Initialize Spark session
        self.spark = self._create_spark_session()
        
    def _create_spark_session(self):
        """Creates and configures a Spark session"""
        spark_conf = self.config['spark']
        
        return SparkSession.builder \
            .appName(spark_conf['app_name']) \
            .master(spark_conf['master']) \
            .config("spark.executor.memory", spark_conf['executor_memory']) \
            .config("spark.executor.cores", spark_conf['executor_cores']) \
            .config("spark.driver.memory", spark_conf['driver_memory']) \
            .config("spark.driver.maxResultSize", spark_conf['max_result_size']) \
            .getOrCreate()
    
    def load_data_from_s3(self):
        """Loads raw data from S3"""
        s3_config = self.config['data_source']['s3']
        s3_path = f"s3a://{s3_config['bucket_name']}/{s3_config['data_path']}"
        
        # Define the data schema
        user_behavior_schema = StructType([
            StructField("user_id", StringType(), False),
            StructField("timestamp", TimestampType(), False),
            StructField("event_type", StringType(), False),
            StructField("item_id", StringType(), True),
            StructField("session_id", StringType(), True),
            StructField("properties", MapType(StringType(), StringType()), True)
        ])
        
        # Read Parquet files from S3
        df = self.spark.read.schema(user_behavior_schema) \
            .parquet(s3_path)
        
        return df
    
    def clean_data(self, df):
        """Data cleaning and preprocessing"""
        # Drop null values
        df = df.na.drop(subset=["user_id", "timestamp", "event_type"])
        
        # Filter invalid records
        df = df.filter(col("timestamp").isNotNull())
        
        # Convert timestamp format (if needed)
        # df = df.withColumn("date", to_date(col("timestamp")))
        
        return df
    
    def partition_data(self, df):
        """Partitions the data for more efficient processing"""
        # Partition by date and event type
        partitioned_df = df \
            .repartition(200, "event_type") \
            .sortWithinPartitions("timestamp")
        
        return partitioned_df
    
    def process_data(self):
        """Main data processing workflow"""
        # Load data
        raw_df = self.load_data_from_s3()
        
        # Clean data
        clean_df = self.clean_data(raw_df)
        
        # Partition data
        processed_df = self.partition_data(clean_df)
        
        # Cache the processed DataFrame to improve performance
        processed_df.cache()
        
        return processed_df