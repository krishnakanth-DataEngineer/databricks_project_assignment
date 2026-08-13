# Databricks notebook source
# MAGIC %md
# MAGIC # Bronze Layer - JSON to Delta Conversion
# MAGIC 
# MAGIC This notebook converts raw JSON data to Delta tables with metadata.
# MAGIC 
# MAGIC ## Process:
# MAGIC 1. Read raw JSON files for each resource type
# MAGIC 2. Extract resources from FHIR bundles
# MAGIC 3. Flatten nested JSON structures
# MAGIC 4. Add metadata columns
# MAGIC 5. Write to Delta tables with partitioning

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.types import *
import json

config = json.loads(spark.conf.get("fhir.config.json"))
date_range = json.loads(spark.conf.get("fhir.date_range"))

print("✓ Configuration loaded - Bronze Layer Processing")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Define JSON Schemas for FHIR Resources

# COMMAND ----------

# Patient schema
patient_schema = StructType([
    StructField("id", StringType(), True),
    StructField("resourceType", StringType(), True),
    StructField("meta", StructType([
        StructField("lastUpdated", StringType(), True)
    ]), True),
    StructField("name", ArrayType(StructType([
        StructField("family", StringType(), True),
        StructField("given", ArrayType(StringType()), True),
        StructField("use", StringType(), True)
    ])), True),
    StructField("gender", StringType(), True),
    StructField("birthDate", StringType(), True),
    StructField("address", ArrayType(StructType([
        StructField("city", StringType(), True),
        StructField("state", StringType(), True),
        StructField("country", StringType(), True),
        StructField("postalCode", StringType(), True)
    ])), True),
    StructField("telecom", ArrayType(StructType([
        StructField("system", StringType(), True),
        StructField("value", StringType(), True)
    ])), True)
])

# Encounter schema
encounter_schema = StructType([
    StructField("id", StringType(), True),
    StructField("resourceType", StringType(), True),
    StructField("status", StringType(), True),
    StructField("class", StructType([
        StructField("code", StringType(), True),
        StructField("display", StringType(), True)
    ]), True),
    StructField("type", ArrayType(StructType([
        StructField("coding", ArrayType(StructType([
            StructField("code", StringType(), True),
            StructField("display", StringType(), True)
        ])), True)
    ])), True),
    StructField("subject", StructType([
        StructField("reference", StringType(), True)
    ]), True),
    StructField("period", StructType([
        StructField("start", StringType(), True),
        StructField("end", StringType(), True)
    ]), True)
])

# Observation schema
observation_schema = StructType([
    StructField("id", StringType(), True),
    StructField("resourceType", StringType(), True),
    StructField("status", StringType(), True),
    StructField("code", StructType([
        StructField("coding", ArrayType(StructType([
            StructField("system", StringType(), True),
            StructField("code", StringType(), True),
            StructField("display", StringType(), True)
        ])), True),
        StructField("text", StringType(), True)
    ]), True),
    StructField("subject", StructType([
        StructField("reference", StringType(), True)
    ]), True),
    StructField("encounter", StructType([
        StructField("reference", StringType(), True)
    ]), True),
    StructField("effectiveDateTime", StringType(), True),
    StructField("valueQuantity", StructType([
        StructField("value", DoubleType(), True),
        StructField("unit", StringType(), True),
        StructField("system", StringType(), True),
        StructField("code", StringType(), True)
    ]), True),
    StructField("valueString", StringType(), True),
    StructField("valueCodeableConcept", StructType([
        StructField("coding", ArrayType(StructType([
            StructField("code", StringType(), True),
            StructField("display", StringType(), True)
        ])), True)
    ]), True)
])

# Condition schema
condition_schema = StructType([
    StructField("id", StringType(), True),
    StructField("resourceType", StringType(), True),
    StructField("clinicalStatus", StructType([
        StructField("coding", ArrayType(StructType([
            StructField("code", StringType(), True)
        ])), True)
    ]), True),
    StructField("verificationStatus", StructType([
        StructField("coding", ArrayType(StructType([
            StructField("code", StringType(), True)
        ])), True)
    ]), True),
    StructField("code", StructType([
        StructField("coding", ArrayType(StructType([
            StructField("system", StringType(), True),
            StructField("code", StringType(), True),
            StructField("display", StringType(), True)
        ])), True),
        StructField("text", StringType(), True)
    ]), True),
    StructField("subject", StructType([
        StructField("reference", StringType(), True)
    ]), True),
    StructField("encounter", StructType([
        StructField("reference", StringType(), True)
    ]), True),
    StructField("onsetDateTime", StringType(), True),
    StructField("recordedDate", StringType(), True)
])

print("✓ Schemas defined")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Functions to Process FHIR Bundles

# COMMAND ----------

def process_fhir_bundle(resource_type, date, schema):
    """
    Process FHIR bundles and extract resources
    
    Args:
        resource_type: Type of FHIR resource (Patient, Encounter, etc.)
        date: Date for the data
        schema: Spark schema for the resource
        
    Returns:
        DataFrame with extracted resources
    """
    raw_path = f"{config['storage']['raw_layer']}/{resource_type.lower()}/{date}"
    
    try:
        # Read all JSON files for this date
        files = dbutils.fs.ls(raw_path)
        
        all_resources = []
        
        for file_info in files:
            if file_info.name.endswith('.json'):
                # Read the bundle
                json_content = dbutils.fs.head(file_info.path, 100000000)  # Read up to 100MB
                bundle = json.loads(json_content)
                
                # Extract resources from bundle
                if 'entry' in bundle:
                    for entry in bundle['entry']:
                        if 'resource' in entry:
                            resource = entry['resource']
                            
                            # Add metadata
                            resource['_extraction_timestamp'] = bundle.get('_metadata', {}).get('extraction_timestamp')
                            resource['_api_url'] = bundle.get('_metadata', {}).get('api_url')
                            resource['_ingestion_date'] = date
                            resource['_source_file'] = file_info.name
                            
                            all_resources.append(json.dumps(resource))
        
        if not all_resources:
            return None
        
        # Create DataFrame from JSON strings
        rdd = spark.sparkContext.parallelize(all_resources)
        df = spark.read.json(rdd, schema=schema)
        
        # Add metadata columns explicitly
        df = df.withColumn("extraction_timestamp", 
                          F.coalesce(F.col("_extraction_timestamp"), F.current_timestamp()))
        df = df.withColumn("ingestion_date", F.lit(date).cast("date"))
        df = df.withColumn("api_url_or_params", F.col("_api_url"))
        df = df.withColumn("source_file_path", F.col("_source_file"))
        
        # Drop temporary columns
        df = df.drop("_extraction_timestamp", "_api_url", "_ingestion_date", "_source_file")
        
        return df
        
    except Exception as e:
        print(f"  ⚠ Error processing {resource_type} for {date}: {str(e)}")
        return None


def write_to_bronze(df, resource_type):
    """
    Write DataFrame to Bronze layer Delta table
    
    Args:
        df: DataFrame to write
        resource_type: Type of resource
    """
    bronze_path = f"{config['storage']['bronze_layer']}/{resource_type.lower()}"
    
    df.write.format("delta") \
        .mode("append") \
        .partitionBy("ingestion_date") \
        .save(bronze_path)
    
    print(f"  ✓ Wrote {df.count()} records to {bronze_path}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Process Patient Resources

# COMMAND ----------

print("="*60)
print("PROCESSING PATIENT RESOURCES TO BRONZE")
print("="*60)

for date in date_range:
    print(f"\n📅 Processing Patient data for {date}...")
    df = process_fhir_bundle("Patient", date, patient_schema)
    if df:
        write_to_bronze(df, "Patient")
    else:
        print(f"  ⚠ No data to process for {date}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Process Encounter Resources

# COMMAND ----------

print("\n" + "="*60)
print("PROCESSING ENCOUNTER RESOURCES TO BRONZE")
print("="*60)

for date in date_range:
    print(f"\n📅 Processing Encounter data for {date}...")
    df = process_fhir_bundle("Encounter", date, encounter_schema)
    if df:
        write_to_bronze(df, "Encounter")
    else:
        print(f"  ⚠ No data to process for {date}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Process Observation Resources

# COMMAND ----------

print("\n" + "="*60)
print("PROCESSING OBSERVATION RESOURCES TO BRONZE")
print("="*60)

for date in date_range:
    print(f"\n📅 Processing Observation data for {date}...")
    df = process_fhir_bundle("Observation", date, observation_schema)
    if df:
        write_to_bronze(df, "Observation")
    else:
        print(f"  ⚠ No data to process for {date}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Process Condition Resources

# COMMAND ----------

print("\n" + "="*60)
print("PROCESSING CONDITION RESOURCES TO BRONZE")
print("="*60)

for date in date_range:
    print(f"\n📅 Processing Condition data for {date}...")
    df = process_fhir_bundle("Condition", date, condition_schema)
    if df:
        write_to_bronze(df, "Condition")
    else:
        print(f"  ⚠ No data to process for {date}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Verify Bronze Tables

# COMMAND ----------

print("\n" + "="*60)
print("BRONZE LAYER VERIFICATION")
print("="*60)

resources = ["patient", "encounter", "observation", "condition"]

for resource in resources:
    bronze_path = f"{config['storage']['bronze_layer']}/{resource}"
    try:
        df = spark.read.format("delta").load(bronze_path)
        count = df.count()
        print(f"\n{resource.upper()}:")
        print(f"  Records: {count}")
        print(f"  Columns: {len(df.columns)}")
        print(f"  Partitions: {df.select('ingestion_date').distinct().count()}")
        
        # Show sample
        print(f"\n  Sample records:")
        df.select("id", "resourceType", "ingestion_date").show(5, truncate=False)
        
    except Exception as e:
        print(f"\n{resource.upper()}: ⚠ Error reading table: {str(e)}")

# COMMAND ----------

# MAGIC %md
# MAGIC ✅ Bronze layer processing complete!  
# MAGIC **Next:** Run `03_Silver_Layer.py` for data cleaning and deduplication
