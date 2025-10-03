import feast
import yaml
import pandas as pd
from datetime import datetime
from pyspark.sql.functions import lit, current_timestamp

class FeatureStore:
    def __init__(self, config_path='config/config.yaml'):
        # Load configuration
        with open(config_path, 'r') as file:
            config = yaml.safe_load(file)
            
        self.fs_config = config['storage']['feature_store']
        self.feast_client = feast.FeatureStore(repo_path="features/")
    
    def save_spark_df_for_feast(self, feature_dfs, bq_client):
        """Saves Spark DataFrames to BigQuery for the Feast feature store
        
        Args:
            feature_dfs: A dictionary containing feature DataFrames
            bq_client: An instance of the BigQuery client
        """
        # Add a timestamp column
        for name, df in feature_dfs.items():
            # Add the feature timestamp column
            df_with_timestamp = df.withColumn("feature_timestamp", current_timestamp())
            
            # Write to BigQuery
            table_name = name  # e.g., "user_features" or "item_features"
            bq_client.spark_df_to_bigquery(df_with_timestamp, table_name, write_mode="overwrite")
            
            print(f"Saved {name} to BigQuery for the Feast feature store")
    
    def get_historical_features(self, entity_df, feature_refs):
        """Gets historical feature data
        
        Args:
            entity_df: DataFrame containing entity IDs and timestamps
            feature_refs: List of feature references, e.g., ["user_features:click_count_7d"]
            
        Returns:
            A DataFrame containing the features
        """
        return self.feast_client.get_historical_features(
            entity_df=entity_df,
            features=feature_refs
        ).to_df()
    
    def get_online_features(self, entity_rows, feature_refs):
        """Gets online feature data
        
        Args:
            entity_rows: A list of entity rows, e.g., [{"user": "user_123"}]
            feature_refs: A list of feature references, e.g., ["user_features:click_count_7d"]
            
        Returns:
            A dictionary containing the features
        """
        return self.feast_client.get_online_features(
            entity_rows=entity_rows,
            features=feature_refs
        ).to_dict()
    
    def materialize(self, start_date, end_date):
        """Materializes features from the offline store to the online store
        
        Args:
            start_date: The start date (datetime object)
            end_date: The end date (datetime object)
        """
        self.feast_client.materialize(start_date, end_date)
        print(f"Materialized features from {start_date} to {end_date} into the online store")