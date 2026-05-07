"""
config/settings.py
Central settings loaded from environment variables with sane defaults.
"""

import os
from dataclasses import dataclass


@dataclass
class KafkaSettings:
    bootstrap_servers: str = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
    schema_registry_url: str = os.getenv("SCHEMA_REGISTRY_URL", "http://localhost:8081")


@dataclass
class PostgresSettings:
    host: str     = os.getenv("POSTGRES_HOST",     "localhost")
    port: int     = int(os.getenv("POSTGRES_PORT", "5432"))
    database: str = os.getenv("POSTGRES_DB",       "pipeline_db")
    user: str     = os.getenv("POSTGRES_USER",     "admin")
    password: str = os.getenv("POSTGRES_PASSWORD", "pipeline_secret")

    @property
    def jdbc_url(self) -> str:
        return f"jdbc:postgresql://{self.host}:{self.port}/{self.database}"

    @property
    def dsn(self) -> str:
        return f"host={self.host} port={self.port} dbname={self.database} user={self.user} password={self.password}"


@dataclass
class MongoSettings:
    uri: str      = os.getenv("MONGO_URI", "mongodb://localhost:27017/pipeline_db")
    database: str = "pipeline_db"


@dataclass
class AzureSettings:
    sql_jdbc_url: str  = os.getenv("AZURE_SQL_JDBC_URL", "")
    sql_user: str      = os.getenv("AZURE_SQL_USER", "")
    sql_password: str  = os.getenv("AZURE_SQL_PASSWORD", "")
    storage_account: str = os.getenv("AZURE_STORAGE_ACCOUNT", "")
    storage_key: str   = os.getenv("AZURE_STORAGE_KEY", "")
    storage_conn_str: str = os.getenv("AZURE_STORAGE_CONNECTION_STRING", "")
    blob_container: str = os.getenv("AZURE_BLOB_CONTAINER", "pipeline-data")


@dataclass
class APISettings:
    openweather_key: str    = os.getenv("OPENWEATHER_API_KEY", "")
    alpha_vantage_key: str  = os.getenv("ALPHA_VANTAGE_API_KEY", "")
    here_api_key: str       = os.getenv("HERE_API_KEY", "")
    twitter_bearer: str     = os.getenv("TWITTER_BEARER_TOKEN", "")


@dataclass
class SparkSettings:
    master: str            = os.getenv("SPARK_MASTER", "spark://spark-master:7077")
    checkpoint_dir: str    = os.getenv("SPARK_CHECKPOINT_DIR", "/tmp/spark-checkpoints")
    shuffle_partitions: int = int(os.getenv("SPARK_SHUFFLE_PARTITIONS", "8"))
    trigger_interval: str  = os.getenv("SPARK_TRIGGER_INTERVAL", "15 seconds")


# Singleton instances
kafka    = KafkaSettings()
postgres = PostgresSettings()
mongo    = MongoSettings()
azure    = AzureSettings()
apis     = APISettings()
spark    = SparkSettings()
