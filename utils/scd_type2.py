"""
Slowly Changing Dimension Type 2 Implementation
Maintains historical records with effective dates
"""

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql.functions import (
    col, current_timestamp, lit, when, hash, concat_ws, 
    to_date, date_format, max as spark_max, coalesce
)
from pyspark.sql.window import Window
from delta.tables import DeltaTable
from typing import List, Optional
from datetime import datetime


class SCDType2:
    """Implements SCD Type 2 logic for Delta tables"""
    
    def __init__(self, spark: SparkSession):
        """
        Initialize SCD Type 2 handler
        
        Args:
            spark: Active Spark session
        """
        self.spark = spark
        
    def add_scd_columns(self, df: DataFrame, is_initial_load: bool = False) -> DataFrame:
        """
        Add SCD Type 2 columns to DataFrame
        
        Args:
            df: Input DataFrame
            is_initial_load: Whether this is initial load (all records are current)
            
        Returns:
            DataFrame with SCD columns
        """
        # Add effective dates
        df = df.withColumn("valid_from", current_timestamp())
        df = df.withColumn("valid_to", lit(None).cast("timestamp"))
        df = df.withColumn("is_current", lit(True))
        
        # Add row hash for change detection
        # Exclude metadata and SCD columns from hash
        exclude_columns = ['valid_from', 'valid_to', 'is_current', 'row_hash',
                          'extraction_timestamp', 'ingestion_date', 
                          'api_url_or_params', 'source_file_path']
        
        hash_columns = [c for c in df.columns if c not in exclude_columns]
        df = df.withColumn("row_hash", 
                          hash(concat_ws("|", *[coalesce(col(c).cast("string"), lit("")) 
                                               for c in hash_columns])))
        
        return df
    
    def calculate_row_hash(self, df: DataFrame, exclude_columns: List[str] = None) -> DataFrame:
        """
        Calculate hash for change detection
        
        Args:
            df: Input DataFrame
            exclude_columns: Columns to exclude from hash calculation
            
        Returns:
            DataFrame with row_hash column
        """
        if exclude_columns is None:
            exclude_columns = ['valid_from', 'valid_to', 'is_current', 'row_hash',
                             'extraction_timestamp', 'ingestion_date']
        
        hash_columns = [c for c in df.columns if c not in exclude_columns]
        
        return df.withColumn("row_hash", 
                           hash(concat_ws("|", *[coalesce(col(c).cast("string"), lit("")) 
                                                for c in hash_columns])))
    
    def apply_scd_type2(self, target_path: str, source_df: DataFrame, 
                       key_columns: List[str], exclude_from_hash: List[str] = None):
        """
        Apply SCD Type 2 logic to merge source data into target table
        
        Args:
            target_path: Path to target Delta table
            source_df: Source DataFrame with new/updated data
            key_columns: Business key columns for matching
            exclude_from_hash: Columns to exclude from hash (beyond defaults)
        """
        # Check if target exists
        try:
            target_table = DeltaTable.forPath(self.spark, target_path)
            target_df = target_table.toDF()
            is_initial_load = False
        except:
            # Initial load
            print("Target table doesn't exist. Performing initial load...")
            result_df = self.add_scd_columns(source_df, is_initial_load=True)
            result_df.write.format("delta").mode("overwrite").save(target_path)
            print(f"✓ Initial load complete: {result_df.count()} records")
            return
        
        # Prepare source data
        if exclude_from_hash:
            default_excludes = ['valid_from', 'valid_to', 'is_current', 'row_hash',
                              'extraction_timestamp', 'ingestion_date']
            exclude_from_hash = list(set(default_excludes + exclude_from_hash))
        
        source_with_hash = self.calculate_row_hash(source_df, exclude_from_hash)
        
        # Get current records from target
        current_records = target_df.filter(col("is_current") == True)
        
        # Build join condition
        join_condition = " AND ".join([f"source.{k} = target.{k}" for k in key_columns])
        
        # Find records that changed
        joined = source_with_hash.alias("source").join(
            current_records.alias("target"),
            [col(f"source.{k}") == col(f"target.{k}") for k in key_columns],
            "left"
        )
        
        # Records that are new or changed
        new_or_changed = joined.filter(
            (col("target.row_hash").isNull()) |  # New records
            (col("source.row_hash") != col("target.row_hash"))  # Changed records
        ).select("source.*")
        
        # Add SCD columns to new/changed records
        new_records = self.add_scd_columns(new_or_changed)
        
        # Get keys of changed records (to expire old versions)
        changed_keys = joined.filter(
            (col("target.row_hash").isNotNull()) &
            (col("source.row_hash") != col("target.row_hash"))
        ).select([f"source.{k}" for k in key_columns]).distinct()
        
        if changed_keys.count() > 0:
            # Expire old versions
            update_condition = " OR ".join([
                f"({' AND '.join([f'target.{k} = changed.{k}' for k in key_columns])})"
            ])
            
            target_table.alias("target").merge(
                changed_keys.alias("changed"),
                " OR ".join([f"target.{k} = changed.{k}" for k in key_columns])
            ).whenMatchedUpdate(
                condition="target.is_current = true",
                set={
                    "valid_to": current_timestamp(),
                    "is_current": lit(False)
                }
            ).execute()
            
            print(f"✓ Expired {changed_keys.count()} changed records")
        
        # Insert new and updated records
        if new_records.count() > 0:
            new_records.write.format("delta").mode("append").save(target_path)
            print(f"✓ Inserted {new_records.count()} new/updated records")
        else:
            print("No new or changed records to insert")
    
    def get_current_records(self, path: str) -> DataFrame:
        """
        Get only current (active) records from SCD Type 2 table
        
        Args:
            path: Delta table path
            
        Returns:
            DataFrame with current records
        """
        df = self.spark.read.format("delta").load(path)
        return df.filter(col("is_current") == True)
    
    def get_historical_records(self, path: str, key_columns: List[str], 
                              as_of_date: Optional[str] = None) -> DataFrame:
        """
        Get records as of a specific date
        
        Args:
            path: Delta table path
            key_columns: Business key columns
            as_of_date: Date to retrieve records for (YYYY-MM-DD)
            
        Returns:
            DataFrame with records valid on specified date
        """
        df = self.spark.read.format("delta").load(path)
        
        if as_of_date:
            as_of_timestamp = lit(as_of_date).cast("timestamp")
            return df.filter(
                (col("valid_from") <= as_of_timestamp) &
                ((col("valid_to").isNull()) | (col("valid_to") > as_of_timestamp))
            )
        else:
            return self.get_current_records(path)
    
    def get_change_history(self, path: str, key_columns: List[str], 
                          key_values: dict) -> DataFrame:
        """
        Get full change history for a specific record
        
        Args:
            path: Delta table path
            key_columns: Business key columns
            key_values: Dictionary of key column values
            
        Returns:
            DataFrame with all versions of the record
        """
        df = self.spark.read.format("delta").load(path)
        
        filter_condition = " AND ".join([f"{k} = '{v}'" for k, v in key_values.items()])
        return df.filter(filter_condition).orderBy(col("valid_from").desc())


def demo_scd_type2():
    """Demonstration of SCD Type 2 functionality"""
    from pyspark.sql import SparkSession
    
    spark = SparkSession.builder.appName("SCD_Type2_Demo").getOrCreate()
    scd = SCDType2(spark)
    
    # Sample data
    data1 = [
        ("P001", "John Doe", "john@email.com", "New York"),
        ("P002", "Jane Smith", "jane@email.com", "Boston")
    ]
    
    df1 = spark.createDataFrame(data1, ["patient_id", "name", "email", "city"])
    
    print("Initial load...")
    scd.apply_scd_type2("/tmp/scd_demo", df1, ["patient_id"])
    
    # Changed data
    data2 = [
        ("P001", "John Doe", "john.doe@email.com", "Chicago"),  # Email and city changed
        ("P003", "Bob Johnson", "bob@email.com", "Seattle")  # New record
    ]
    
    df2 = spark.createDataFrame(data2, ["patient_id", "name", "email", "city"])
    
    print("\nApplying updates...")
    scd.apply_scd_type2("/tmp/scd_demo", df2, ["patient_id"])
    
    print("\nCurrent records:")
    scd.get_current_records("/tmp/scd_demo").show()


if __name__ == "__main__":
    demo_scd_type2()
