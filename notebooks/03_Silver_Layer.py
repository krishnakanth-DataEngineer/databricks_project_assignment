# Databricks notebook source
# MAGIC %md
# MAGIC # Silver Layer - Data Cleaning and SCD Type 2
# MAGIC 
# MAGIC This notebook:
# MAGIC 1. Reads data from Bronze layer
# MAGIC 2. Cleans and deduplicates records
# MAGIC 3. Implements SCD Type 2 for historical tracking
# MAGIC 4. Ensures data quality
# MAGIC 5. Writes to Silver layer

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.window import Window
from delta.tables import DeltaTable
import json

config = json.loads(spark.conf.get("fhir.config.json"))

print("✓ Silver Layer Processing")

# COMMAND ----------

# MAGIC %md
# MAGIC ## SCD Type 2 Helper Functions

# COMMAND ----------

def calculate_row_hash(df, exclude_cols):
    """Calculate hash for change detection"""
    hash_cols = [c for c in df.columns if c not in exclude_cols]
    return df.withColumn("row_hash", 
                        F.hash(F.concat_ws("|", *[F.coalesce(F.col(c).cast("string"), F.lit("")) 
                                                  for c in hash_cols])))


def add_scd_columns(df):
    """Add SCD Type 2 columns"""
    return df.withColumn("valid_from", F.current_timestamp()) \
             .withColumn("valid_to", F.lit(None).cast("timestamp")) \
             .withColumn("is_current", F.lit(True))


def apply_scd_type2(spark, target_path, source_df, key_column, resource_name):
    """
    Apply SCD Type 2 logic
    
    Args:
        spark: Spark session
        target_path: Path to target Delta table
        source_df: Source DataFrame
        key_column: Business key column (e.g., 'id')
        resource_name: Name of the resource type
    """
    # Check if target exists
    try:
        target_table = DeltaTable.forPath(spark, target_path)
        is_initial_load = False
    except:
        # Initial load
        print(f"  Initial load for {resource_name}")
        
        # Calculate hash and add SCD columns
        exclude_cols = ['extraction_timestamp', 'ingestion_date', 'api_url_or_params', 
                       'source_file_path', 'valid_from', 'valid_to', 'is_current', 'row_hash']
        result_df = calculate_row_hash(source_df, exclude_cols)
        result_df = add_scd_columns(result_df)
        
        result_df.write.format("delta") \
            .mode("overwrite") \
            .partitionBy("ingestion_date") \
            .save(target_path)
        
        print(f"  ✓ Initial load: {result_df.count()} records")
        return
    
    # Incremental load with SCD Type 2
    exclude_cols = ['extraction_timestamp', 'ingestion_date', 'api_url_or_params', 
                   'source_file_path', 'valid_from', 'valid_to', 'is_current', 'row_hash']
    
    source_with_hash = calculate_row_hash(source_df, exclude_cols)
    
    # Get current records from target
    target_df = target_table.toDF()
    current_records = target_df.filter(F.col("is_current") == True)
    
    # Find changed records
    joined = source_with_hash.alias("source").join(
        current_records.alias("target"),
        F.col(f"source.{key_column}") == F.col(f"target.{key_column}"),
        "left"
    )
    
    # New or changed records
    new_or_changed = joined.filter(
        (F.col("target.row_hash").isNull()) |  # New
        (F.col("source.row_hash") != F.col("target.row_hash"))  # Changed
    ).select("source.*")
    
    if new_or_changed.count() > 0:
        # Find changed records to expire
        changed_keys = joined.filter(
            (F.col("target.row_hash").isNotNull()) &
            (F.col("source.row_hash") != F.col("target.row_hash"))
        ).select(F.col(f"source.{key_column}")).distinct()
        
        if changed_keys.count() > 0:
            # Expire old versions
            target_table.alias("target").merge(
                changed_keys.alias("changed"),
                f"target.{key_column} = changed.{key_column}"
            ).whenMatchedUpdate(
                condition="target.is_current = true",
                set={
                    "valid_to": F.current_timestamp(),
                    "is_current": F.lit(False)
                }
            ).execute()
            
            print(f"  ✓ Expired {changed_keys.count()} changed records")
        
        # Insert new and updated records
        new_records = add_scd_columns(new_or_changed)
        new_records.write.format("delta").mode("append").save(target_path)
        print(f"  ✓ Inserted {new_records.count()} new/updated records")
    else:
        print(f"  No changes detected")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Data Cleaning Functions

# COMMAND ----------

def clean_patient_data(df):
    """Clean and transform Patient data"""
    # Flatten name array (take first name)
    df = df.withColumn("family_name", 
                      F.when(F.size(F.col("name")) > 0, F.col("name")[0]["family"])
                       .otherwise(None))
    df = df.withColumn("given_names", 
                      F.when(F.size(F.col("name")) > 0, 
                            F.concat_ws(" ", F.col("name")[0]["given"]))
                       .otherwise(None))
    df = df.withColumn("full_name", 
                      F.concat_ws(" ", F.col("given_names"), F.col("family_name")))
    
    # Flatten address (take first address)
    df = df.withColumn("city", 
                      F.when(F.size(F.col("address")) > 0, F.col("address")[0]["city"])
                       .otherwise(None))
    df = df.withColumn("state", 
                      F.when(F.size(F.col("address")) > 0, F.col("address")[0]["state"])
                       .otherwise(None))
    df = df.withColumn("country", 
                      F.when(F.size(F.col("address")) > 0, F.col("address")[0]["country"])
                       .otherwise(None))
    
    # Parse last updated timestamp
    df = df.withColumn("last_updated", 
                      F.to_timestamp(F.col("meta.lastUpdated")))
    
    # Select relevant columns
    df = df.select(
        "id", "resourceType", "family_name", "given_names", "full_name",
        "gender", "birthDate", "city", "state", "country",
        "last_updated", "extraction_timestamp", "ingestion_date",
        "api_url_or_params", "source_file_path"
    )
    
    # Remove duplicates within this batch (keep latest by extraction_timestamp)
    window = Window.partitionBy("id").orderBy(F.col("extraction_timestamp").desc())
    df = df.withColumn("row_num", F.row_number().over(window))
    df = df.filter(F.col("row_num") == 1).drop("row_num")
    
    return df


def clean_encounter_data(df):
    """Clean and transform Encounter data"""
    # Extract patient ID from reference
    df = df.withColumn("patient_id", 
                      F.regexp_extract(F.col("subject.reference"), r"Patient/(.*)", 1))
    
    # Extract class information
    df = df.withColumn("encounter_class", F.col("class.code"))
    df = df.withColumn("encounter_class_display", F.col("class.display"))
    
    # Extract period dates
    df = df.withColumn("start_date", F.to_timestamp(F.col("period.start")))
    df = df.withColumn("end_date", F.to_timestamp(F.col("period.end")))
    
    # Select relevant columns
    df = df.select(
        "id", "resourceType", "status", "patient_id",
        "encounter_class", "encounter_class_display",
        "start_date", "end_date",
        "extraction_timestamp", "ingestion_date",
        "api_url_or_params", "source_file_path"
    )
    
    # Remove duplicates
    window = Window.partitionBy("id").orderBy(F.col("extraction_timestamp").desc())
    df = df.withColumn("row_num", F.row_number().over(window))
    df = df.filter(F.col("row_num") == 1).drop("row_num")
    
    return df


def clean_observation_data(df):
    """Clean and transform Observation data"""
    # Extract patient and encounter IDs
    df = df.withColumn("patient_id", 
                      F.regexp_extract(F.col("subject.reference"), r"Patient/(.*)", 1))
    df = df.withColumn("encounter_id", 
                      F.regexp_extract(F.col("encounter.reference"), r"Encounter/(.*)", 1))
    
    # Extract observation code
    df = df.withColumn("observation_code", 
                      F.when(F.size(F.col("code.coding")) > 0, 
                            F.col("code.coding")[0]["code"])
                       .otherwise(None))
    df = df.withColumn("observation_display", 
                      F.when(F.size(F.col("code.coding")) > 0, 
                            F.col("code.coding")[0]["display"])
                       .otherwise(F.col("code.text")))
    
    # Extract values
    df = df.withColumn("value_quantity", F.col("valueQuantity.value"))
    df = df.withColumn("value_unit", F.col("valueQuantity.unit"))
    df = df.withColumn("value_string", F.col("valueString"))
    
    # Parse effective datetime
    df = df.withColumn("effective_datetime", F.to_timestamp(F.col("effectiveDateTime")))
    
    # Select relevant columns
    df = df.select(
        "id", "resourceType", "status", "patient_id", "encounter_id",
        "observation_code", "observation_display",
        "value_quantity", "value_unit", "value_string",
        "effective_datetime",
        "extraction_timestamp", "ingestion_date",
        "api_url_or_params", "source_file_path"
    )
    
    # Remove duplicates
    window = Window.partitionBy("id").orderBy(F.col("extraction_timestamp").desc())
    df = df.withColumn("row_num", F.row_number().over(window))
    df = df.filter(F.col("row_num") == 1).drop("row_num")
    
    return df


def clean_condition_data(df):
    """Clean and transform Condition data"""
    # Extract patient and encounter IDs
    df = df.withColumn("patient_id", 
                      F.regexp_extract(F.col("subject.reference"), r"Patient/(.*)", 1))
    df = df.withColumn("encounter_id", 
                      F.regexp_extract(F.col("encounter.reference"), r"Encounter/(.*)", 1))
    
    # Extract clinical status
    df = df.withColumn("clinical_status", 
                      F.when(F.size(F.col("clinicalStatus.coding")) > 0, 
                            F.col("clinicalStatus.coding")[0]["code"])
                       .otherwise(None))
    
    # Extract condition code
    df = df.withColumn("condition_code", 
                      F.when(F.size(F.col("code.coding")) > 0, 
                            F.col("code.coding")[0]["code"])
                       .otherwise(None))
    df = df.withColumn("condition_display", 
                      F.when(F.size(F.col("code.coding")) > 0, 
                            F.col("code.coding")[0]["display"])
                       .otherwise(F.col("code.text")))
    
    # Parse dates
    df = df.withColumn("onset_datetime", F.to_timestamp(F.col("onsetDateTime")))
    df = df.withColumn("recorded_date", F.to_timestamp(F.col("recordedDate")))
    
    # Select relevant columns
    df = df.select(
        "id", "resourceType", "clinical_status", "patient_id", "encounter_id",
        "condition_code", "condition_display",
        "onset_datetime", "recorded_date",
        "extraction_timestamp", "ingestion_date",
        "api_url_or_params", "source_file_path"
    )
    
    # Remove duplicates
    window = Window.partitionBy("id").orderBy(F.col("extraction_timestamp").desc())
    df = df.withColumn("row_num", F.row_number().over(window))
    df = df.filter(F.col("row_num") == 1).drop("row_num")
    
    return df

# COMMAND ----------

# MAGIC %md
# MAGIC ## Process Patient to Silver

# COMMAND ----------

print("="*60)
print("PROCESSING PATIENT TO SILVER LAYER")
print("="*60)

bronze_path = f"{config['storage']['bronze_layer']}/patient"
silver_path = f"{config['storage']['silver_layer']}/patient"

try:
    bronze_df = spark.read.format("delta").load(bronze_path)
    cleaned_df = clean_patient_data(bronze_df)
    apply_scd_type2(spark, silver_path, cleaned_df, "id", "Patient")
except Exception as e:
    print(f"  ⚠ Error: {str(e)}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Process Encounter to Silver

# COMMAND ----------

print("\n" + "="*60)
print("PROCESSING ENCOUNTER TO SILVER LAYER")
print("="*60)

bronze_path = f"{config['storage']['bronze_layer']}/encounter"
silver_path = f"{config['storage']['silver_layer']}/encounter"

try:
    bronze_df = spark.read.format("delta").load(bronze_path)
    cleaned_df = clean_encounter_data(bronze_df)
    apply_scd_type2(spark, silver_path, cleaned_df, "id", "Encounter")
except Exception as e:
    print(f"  ⚠ Error: {str(e)}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Process Observation to Silver

# COMMAND ----------

print("\n" + "="*60)
print("PROCESSING OBSERVATION TO SILVER LAYER")
print("="*60)

bronze_path = f"{config['storage']['bronze_layer']}/observation"
silver_path = f"{config['storage']['silver_layer']}/observation"

try:
    bronze_df = spark.read.format("delta").load(bronze_path)
    cleaned_df = clean_observation_data(bronze_df)
    apply_scd_type2(spark, silver_path, cleaned_df, "id", "Observation")
except Exception as e:
    print(f"  ⚠ Error: {str(e)}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Process Condition to Silver

# COMMAND ----------

print("\n" + "="*60)
print("PROCESSING CONDITION TO SILVER LAYER")
print("="*60)

bronze_path = f"{config['storage']['bronze_layer']}/condition"
silver_path = f"{config['storage']['silver_layer']}/condition"

try:
    bronze_df = spark.read.format("delta").load(bronze_path)
    cleaned_df = clean_condition_data(bronze_df)
    apply_scd_type2(spark, silver_path, cleaned_df, "id", "Condition")
except Exception as e:
    print(f"  ⚠ Error: {str(e)}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Verify Silver Layer

# COMMAND ----------

print("\n" + "="*60)
print("SILVER LAYER VERIFICATION")
print("="*60)

resources = ["patient", "encounter", "observation", "condition"]

for resource in resources:
    silver_path = f"{config['storage']['silver_layer']}/{resource}"
    try:
        df = spark.read.format("delta").load(silver_path)
        
        total_count = df.count()
        current_count = df.filter(F.col("is_current") == True).count()
        historical_count = total_count - current_count
        
        print(f"\n{resource.upper()}:")
        print(f"  Total Records: {total_count}")
        print(f"  Current Records: {current_count}")
        print(f"  Historical Records: {historical_count}")
        
        # Show sample current records
        print(f"\n  Sample current records:")
        df.filter(F.col("is_current") == True) \
          .select("id", "is_current", "valid_from") \
          .show(3, truncate=False)
        
    except Exception as e:
        print(f"\n{resource.upper()}: ⚠ Error: {str(e)}")

# COMMAND ----------

# MAGIC %md
# MAGIC ✅ Silver layer complete with SCD Type 2!  
# MAGIC **Next:** Run `04_Gold_Layer.py` for analytics views
