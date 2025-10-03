from pyspark.sql import functions as F
from pyspark.sql.window import Window
from datetime import datetime, timedelta

class FeatureEngineering:
    def __init__(self, spark, processed_df):
        self.spark = spark
        self.df = processed_df
        
    def create_user_features(self):
        """Creates user-level features"""
        # Define time windows
        current_date = datetime.now()
        date_7d_ago = current_date - timedelta(days=7)
        date_30d_ago = current_date - timedelta(days=30)
        
        # Filter recent data
        df_recent = self.df.filter(F.col("timestamp") >= F.lit(date_30d_ago))
        
        # Click count statistics (7 days)
        click_counts_7d = df_recent \
            .filter((F.col("event_type") == "click") & (F.col("timestamp") >= F.lit(date_7d_ago))) \
            .groupBy("user_id") \
            .agg(F.count("*").alias("click_count_7d"))
        
        # Purchase count statistics (30 days)
        purchase_counts_30d = df_recent \
            .filter(F.col("event_type") == "purchase") \
            .groupBy("user_id") \
            .agg(F.count("*").alias("purchase_count_30d"))
        
        # Average session duration
        session_window = Window.partitionBy("user_id", "session_id").orderBy("timestamp")
        
        session_df = self.df \
            .withColumn("next_timestamp", F.lead("timestamp").over(session_window)) \
            .withColumn("time_diff_seconds", 
                        F.when(F.col("next_timestamp").isNotNull(), 
                               F.unix_timestamp("next_timestamp") - F.unix_timestamp("timestamp")) \
                        .otherwise(0))
        
        session_duration = session_df \
            .groupBy("user_id", "session_id") \
            .agg(F.sum("time_diff_seconds").alias("session_duration_seconds"))
        
        session_duration_avg = session_duration \
            .groupBy("user_id") \
            .agg(F.avg("session_duration_seconds").alias("session_duration_avg"))
        
        # Product view count
        product_view_count = df_recent \
            .filter(F.col("event_type") == "view") \
            .groupBy("user_id") \
            .agg(F.countDistinct("item_id").alias("product_view_count"))
        
        # Merge user features
        user_features = click_counts_7d \
            .join(purchase_counts_30d, "user_id", "outer") \
            .join(session_duration_avg, "user_id", "outer") \
            .join(product_view_count, "user_id", "outer") \
            .na.fill(0)  # Fill null values with 0
        
        return user_features
    
    def create_item_features(self):
        """Creates item-level features"""
        # Filter the last 30 days of data
        current_date = datetime.now()
        date_30d_ago = current_date - timedelta(days=30)
        df_recent = self.df.filter(F.col("timestamp") >= F.lit(date_30d_ago))
        
        # Item popularity score
        item_views = df_recent \
            .filter(F.col("event_type") == "view") \
            .groupBy("item_id") \
            .agg(F.count("*").alias("view_count"))
        
        item_clicks = df_recent \
            .filter(F.col("event_type") == "click") \
            .groupBy("item_id") \
            .agg(F.count("*").alias("click_count"))
        
        item_purchases = df_recent \
            .filter(F.col("event_type") == "purchase") \
            .groupBy("item_id") \
            .agg(F.count("*").alias("purchase_count"))
        
        # Calculate click-through rate and conversion rate
        popularity_df = item_views \
            .join(item_clicks, "item_id", "outer") \
            .join(item_purchases, "item_id", "outer") \
            .na.fill(0)
        
        # Calculate category click-through rate
        # Assume item category is stored in properties
        category_df = df_recent \
            .filter(F.col("properties").isNotNull() & F.col("properties").getItem("category").isNotNull()) \
            .withColumn("category", F.col("properties").getItem("category"))
        
        category_views = category_df \
            .filter(F.col("event_type") == "view") \
            .groupBy("category") \
            .agg(F.count("*").alias("category_view_count"))
        
        category_clicks = category_df \
            .filter(F.col("event_type") == "click") \
            .groupBy("category") \
            .agg(F.count("*").alias("category_click_count"))
        
        category_ctr = category_views \
            .join(category_clicks, "category", "outer") \
            .na.fill(0) \
            .withColumn("category_click_through_rate", 
                        F.when(F.col("category_view_count") > 0, 
                               F.col("category_click_count") / F.col("category_view_count")) \
                        .otherwise(0))
        
        # Item discount rate (assume price info is stored in properties)
        price_df = df_recent \
            .filter(
                F.col("properties").isNotNull() & 
                F.col("properties").getItem("original_price").isNotNull() & 
                F.col("properties").getItem("sale_price").isNotNull()
            ) \
            .withColumn("original_price", F.col("properties").getItem("original_price").cast("double")) \
            .withColumn("sale_price", F.col("properties").getItem("sale_price").cast("double")) \
            .withColumn("discount_rate", 
                        F.when(F.col("original_price") > 0,
                               1 - (F.col("sale_price") / F.col("original_price"))) \
                        .otherwise(0))
        
        discount_rate_avg = price_df \
            .groupBy("item_id") \
            .agg(F.avg("discount_rate").alias("price_discount_rate"))
        
        # Merge item features
        item_features = popularity_df \
            .withColumn("popularity_score", 
                        F.col("view_count") * 1 + F.col("click_count") * 2 + F.col("purchase_count") * 5) \
            .select("item_id", "popularity_score") \
            .join(discount_rate_avg, "item_id", "outer") \
            .na.fill(0)
        
        # Add category information and click-through rate
        item_categories = category_df \
            .select("item_id", "category") \
            .dropDuplicates(["item_id"])
        
        item_features = item_features \
            .join(item_categories, "item_id", "left") \
            .join(category_ctr, "category", "left") \
            .na.fill(0)
        
        return item_features
    
    def generate_all_features(self):
        """Generates all features and returns them"""
        user_features = self.create_user_features()
        item_features = self.create_item_features()
        
        return {
            "user_features": user_features,
            "item_features": item_features
        }