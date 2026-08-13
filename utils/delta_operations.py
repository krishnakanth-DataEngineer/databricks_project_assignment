"""
Delta Lake Operations
Utilities for working with Delta tables in Databricks
"""

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql.functions import col, current_timestamp, lit, to_date
from delta.tables import DeltaTable
from typing import Optional, List


class DeltaOperations:
    """Helper class for Delta table operations"""
    
    def __init__(self, spark: SparkSession):
        """
        Initialize Delta operations helper
        
        Args:
            spark: Active Spark session
        """
        self.spark = spark
        
    def write_to_delta(self, df: DataFrame, path: str, mode: str = "append", 
                      partition_by: Optional[List[str]] = None):
        """
        Write DataFrame to Delta table
        
        Args:
            df: DataFrame to write
            path: Delta table path
            mode: Write mode (append, overwrite, etc.)
            partition_by: List of columns to partition by
        """
        writer = df.write.format("delta").mode(mode)
        
        if partition_by:
            writer = writer.partitionBy(*partition_by)
            
        writer.save(path)
        print(f"✓ Written {df.count()} records to {path}")
        
    def read_from_delta(self, path: str) -> DataFrame:
        """
        Read Delta table
        
        Args:
            path: Delta table path
            
        Returns:
            DataFrame
        """
        return self.spark.read.format("delta").load(path)
    
    def table_exists(self, path: str) -> bool:
        """
        Check if Delta table exists
        
        Args:
            path: Delta table path
            
        Returns:
            True if table exists
        """
        try:
            DeltaTable.forPath(self.spark, path)
            return True
        except:
            return False
    
    def optimize_table(self, path: str):
        """
        Optimize Delta table (compaction and Z-ordering)
        
        Args:
            path: Delta table path
        """
        delta_table = DeltaTable.forPath(self.spark, path)
        delta_table.optimize().executeCompaction()
        print(f"✓ Optimized table at {path}")
        
    def vacuum_table(self, path: str, retention_hours: int = 168):
        """
        Clean up old files in Delta table
        
        Args:
            path: Delta table path
            retention_hours: Retention period in hours (default 7 days)
        """
        delta_table = DeltaTable.forPath(self.spark, path)
        delta_table.vacuum(retention_hours)
        print(f"✓ Vacuumed table at {path} (retention: {retention_hours}h)")
        
    def get_table_history(self, path: str, limit: int = 10) -> DataFrame:
        """
        Get Delta table history
        
        Args:
            path: Delta table path
            limit: Number of history records to return
            
        Returns:
            DataFrame with table history
        """
        delta_table = DeltaTable.forPath(self.spark, path)
        return delta_table.history(limit)
    
    def merge_data(self, target_path: str, source_df: DataFrame, 
                   merge_key: str, update_columns: List[str] = None):
        """
        Merge (upsert) data into Delta table
        
        Args:
            target_path: Target Delta table path
            source_df: Source DataFrame
            merge_key: Column to merge on
            update_columns: Columns to update (if None, update all)
        """
        if not self.table_exists(target_path):
            # If table doesn't exist, just write it
            self.write_to_delta(source_df, target_path, mode="overwrite")
            return
            
        target_table = DeltaTable.forPath(self.spark, target_path)
        
        # Build update dict
        if update_columns:
            update_dict = {col: f"source.{col}" for col in update_columns}
        else:
            update_dict = {col: f"source.{col}" for col in source_df.columns}
        
        # Perform merge
        target_table.alias("target").merge(
            source_df.alias("source"),
            f"target.{merge_key} = source.{merge_key}"
        ).whenMatchedUpdate(set=update_dict).whenNotMatchedInsertAll().execute()
        
        print(f"✓ Merged data into {target_path}")
    
    def create_or_replace_view(self, path: str, view_name: str):
        """
        Create or replace a view from Delta table
        
        Args:
            path: Delta table path
            view_name: Name for the view
        """
        df = self.read_from_delta(path)
        df.createOrReplaceTempView(view_name)
        print(f"✓ Created view {view_name} from {path}")
        
    def get_table_stats(self, path: str) -> dict:
        """
        Get basic statistics about Delta table
        
        Args:
            path: Delta table path
            
        Returns:
            Dictionary with table statistics
        """
        df = self.read_from_delta(path)
        
        stats = {
            'record_count': df.count(),
            'columns': len(df.columns),
            'column_names': df.columns,
            'partitions': df.rdd.getNumPartitions()
        }
        
        return stats
    
    def add_metadata_columns(self, df: DataFrame, source_info: dict = None) -> DataFrame:
        """
        Add standard metadata columns to DataFrame
        
        Args:
            df: Input DataFrame
            source_info: Dictionary with source information
            
        Returns:
            DataFrame with metadata columns
        """
        df = df.withColumn("extraction_timestamp", current_timestamp())
        df = df.withColumn("ingestion_date", to_date(current_timestamp()))
        
        if source_info:
            if 'api_url' in source_info:
                df = df.withColumn("api_url_or_params", lit(source_info['api_url']))
            if 'source_file' in source_info:
                df = df.withColumn("source_file_path", lit(source_info['source_file']))
                
        return df


def configure_delta_lake(spark: SparkSession):
    """
    Configure Spark session for Delta Lake
    
    Args:
        spark: Spark session to configure
    """
    spark.conf.set("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
    spark.conf.set("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
    spark.conf.set("spark.databricks.delta.retentionDurationCheck.enabled", "false")
    spark.conf.set("spark.databricks.delta.properties.defaults.enableChangeDataFeed", "true")
    print("✓ Delta Lake configured")
