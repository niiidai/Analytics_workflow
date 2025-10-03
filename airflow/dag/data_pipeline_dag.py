from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.empty import EmptyOperator
import sys, os

# Add the project root directory to the Python path
sys.path.append(os.path.join(os.path.dirname(__file__), '../..'))

from spark.data_processor import DataProcessor
from spark.feature_engineering import FeatureEngineering
from storage.bigquery_client import BigQueryClient
from features.feature_store import FeatureStore

# Default parameters
default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime(2025, 9, 1),
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

# Define the DAG
dag = DAG(
    'user_behavior_data_pipeline',
    default_args=default_args,
    description='Process user behavior data and generate features',
    schedule_interval=timedelta(days=1),
    catchup=False
)

# Task functions
def process_data(**context):
    """Data processing task"""
    processor = DataProcessor()
    processed_df = processor.process_data()
    
    # Store the processed DataFrame in XCom
    context['ti'].xcom_push(key='processed_df', value=processed_df)
    
    return "Data processing complete"

def engineer_features(**context):
    """Feature engineering task"""
    # Get the processed DataFrame from XCom
    processed_df = context['ti'].xcom_pull(task_ids='process_data', key='processed_df')
    
    # Create the feature engineering object
    feature_engineer = FeatureEngineering(processed_df.sparkSession, processed_df)
    
    # Generate features
    feature_dfs = feature_engineer.generate_all_features()
    
    # Store the feature DataFrames in XCom (Note: In practice, large DataFrames should be passed via external storage)
    context['ti'].xcom_push(key='feature_dfs', value=feature_dfs)
    
    return "Feature engineering complete"

def save_to_bigquery(**context):
    """Save to BigQuery task"""
    # Get the feature DataFrames from XCom
    feature_dfs = context['ti'].xcom_pull(task_ids='engineer_features', key='feature_dfs')
    
    # Create BigQuery client
    bq_client = BigQueryClient()
    
    # Save features to BigQuery
    for name, df in feature_dfs.items():
        bq_client.spark_df_to_bigquery(df, name, write_mode="overwrite")
    
    return "Saved to BigQuery"

def update_feature_store(**context):
    """Update feature store task"""
    # Get the feature DataFrames
    feature_dfs = context['ti'].xcom_pull(task_ids='engineer_features', key='feature_dfs')
    
    # Create BigQuery client and Feature Store client
    bq_client = BigQueryClient()
    fs_client = FeatureStore()
    
    # Save features for Feast
    fs_client.save_spark_df_for_feast(feature_dfs, bq_client)
    
    # Materialize the last 7 days of features to the online store
    end_date = datetime.now()
    start_date = end_date - timedelta(days=7)
    fs_client.materialize(start_date, end_date)
    
    return "Feature store has been updated"

# Define tasks
start = EmptyOperator(task_id='start', dag=dag)

process_data_task = PythonOperator(
    task_id='process_data',
    python_callable=process_data,
    provide_context=True,
    dag=dag,
)

engineer_features_task = PythonOperator(
    task_id='engineer_features',
    python_callable=engineer_features,
    provide_context=True,
    dag=dag,
)

save_to_bigquery_task = PythonOperator(
    task_id='save_to_bigquery',
    python_callable=save_to_bigquery,
    provide_context=True,
    dag=dag,
)

update_feature_store_task = PythonOperator(
    task_id='update_feature_store',
    python_callable=update_feature_store,
    provide_context=True,
    dag=dag,
)

end = EmptyOperator(task_id='end', dag=dag)

# Set task dependencies
start >> process_data_task >> engineer_features_task >> save_to_bigquery_task >> update_feature_store_task >> end