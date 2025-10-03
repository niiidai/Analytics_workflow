from google.cloud import bigquery
import yaml
import pandas as pd

class BigQueryClient:
    def __init__(self, config_path='config/config.yaml'):
        # Load configuration
        with open(config_path, 'r') as file:
            config = yaml.safe_load(file)
            
        self.bq_config = config['storage']['bigquery']
        self.client = bigquery.Client(project=self.bq_config['project_id'])
        self.dataset_id = self.bq_config['dataset_id']
        self.project_id = self.bq_config['project_id']
        self.location = self.bq_config.get('location', 'US')
        
        # Ensure the dataset exists
        self._ensure_dataset_exists()
        
    def _ensure_dataset_exists(self):
        """Ensures the BigQuery dataset exists, creates it if it does not."""
        dataset_ref = self.client.dataset(self.dataset_id)
        
        try:
            self.client.get_dataset(dataset_ref)
            print(f"Dataset {self.dataset_id} already exists")
        except Exception:
            # Dataset does not exist, create it
            dataset = bigquery.Dataset(dataset_ref)
            dataset.location = self.location
            dataset = self.client.create_dataset(dataset)
            print(f"Created dataset {self.dataset_id}")
    
    def spark_df_to_bigquery(self, df, table_name, write_mode="overwrite", temp_gcs_bucket=None):
        """Writes a Spark DataFrame to BigQuery
        
        Args:
            df: Spark DataFrame
            table_name: BigQuery table name
            write_mode: Write mode (append/overwrite)
            temp_gcs_bucket: Temporary GCS bucket (optional)
        """
        # Full table name
        table_id = f"{self.project_id}.{self.dataset_id}.{table_name}"
        
        # Set BigQuery write options
        write_options = {
            "table": table_id,
            "temporaryGcsBucket": temp_gcs_bucket,
            "writeMethod": "direct" if not temp_gcs_bucket else "indirect"
        }
        
        # Write to BigQuery
        df.write.format("bigquery") \
            .option("writeDisposition", "WRITE_TRUNCATE" if write_mode == "overwrite" else "WRITE_APPEND") \
            .options(**write_options) \
            .mode(write_mode) \
            .save()
        
        print(f"Wrote data to BigQuery table {table_id}")
    
    def execute_query(self, query):
        """Executes a BigQuery query and returns the result."""
        query_job = self.client.query(query)
        return query_job.result().to_dataframe()
    
    def _table_exists(self, table_name):
        """Checks if a table exists."""
        table_id = f"{self.project_id}.{self.dataset_id}.{table_name}"
        try:
            self.client.get_table(table_id)
            return True
        except Exception:
            return False