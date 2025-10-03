from datetime import timedelta
import yaml
from feast import Entity, Feature, FeatureView, ValueType
from feast.data_source import FileSource, BigQuerySource
from google.protobuf.duration_pb2 import Duration

# Load configuration
with open('config/config.yaml', 'r') as file:
    config = yaml.safe_load(file)

# Get BigQuery configuration
bq_config = config['storage']['bigquery']
project_id = bq_config['project_id']
dataset_id = bq_config['dataset_id']

# Define entities
user = Entity(
    name="user",
    description="User ID",
    value_type=ValueType.STRING,
)

item = Entity(
    name="item",
    description="Item ID",
    value_type=ValueType.STRING,
)

# User feature data source
user_source = BigQuerySource(
    table=f"{project_id}.{dataset_id}.user_features",
    event_timestamp_column="feature_timestamp",
)

# Item feature data source
item_source = BigQuerySource(
    table=f"{project_id}.{dataset_id}.item_features",
    event_timestamp_column="feature_timestamp",
)

# User feature view
user_features_view = FeatureView(
    name="user_features",
    entities=["user"],
    ttl=Duration(seconds=int(timedelta(days=7).total_seconds())),
    features=[
        Feature(name="click_count_7d", dtype=ValueType.INT64),
        Feature(name="purchase_count_30d", dtype=ValueType.INT64),
        Feature(name="session_duration_avg", dtype=ValueType.FLOAT),
        Feature(name="product_view_count", dtype=ValueType.INT64),
    ],
    online=True,
    batch_source=user_source,
    tags={},
)

# Item feature view
item_features_view = FeatureView(
    name="item_features",
    entities=["item"],
    ttl=Duration(seconds=int(timedelta(days=7).total_seconds())),
    features=[
        Feature(name="popularity_score", dtype=ValueType.FLOAT),
        Feature(name="category_click_through_rate", dtype=ValueType.FLOAT),
        Feature(name="price_discount_rate", dtype=ValueType.FLOAT),
    ],
    online=True,
    batch_source=item_source,
    tags={},
)