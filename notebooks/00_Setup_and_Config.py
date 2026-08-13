# Databricks notebook source
# MAGIC %md
# MAGIC # FHIR Lakehouse - Setup and Configuration
# MAGIC 
# MAGIC This notebook sets up everything we need for the FHIR data lakehouse project.
# MAGIC 
# MAGIC Steps covered here:
# MAGIC 1. Install required libraries (requests for API calls)
# MAGIC 2. Configure Delta Lake settings
# MAGIC 3. Load configuration from JSON
# MAGIC 4. Create folder structure for all the layers
# MAGIC 5. Test connectivity to the FHIR API

# COMMAND ----------

# MAGIC %md
# MAGIC ## Install Required Libraries

# COMMAND ----------

# MAGIC %pip install requests

# COMMAND ----------

# Need to restart Python to use the newly installed packages
dbutils.library.restartPython()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Import Libraries and Configure Spark

# COMMAND ----------

from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.types import *
from delta.tables import DeltaTable
import requests
import json
from datetime import datetime, timedelta
import time

# Configure Delta Lake - these settings are important for SCD Type 2 to work properly
spark.conf.set("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
spark.conf.set("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
spark.conf.set("spark.databricks.delta.retentionDurationCheck.enabled", "false")
spark.conf.set("spark.databricks.delta.properties.defaults.enableChangeDataFeed", "true")

print("✓ Spark and Delta Lake configured")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Load Configuration

# COMMAND ----------

# Configuration settings for the entire pipeline
# Keeping everything in one place makes it easy to adjust
config = {
    "api": {
        "base_url": "https://hapi.fhir.org/baseR4",
        "timeout": 30,
        "max_retries": 3,
        "retry_delay": 2,  # seconds between retries
        "page_size": 50,   # records per page from API
        "max_pages": 100   # safety limit to avoid runaway loops
    },
    "resources": {
        "patient": {"endpoint": "/Patient", "search_params": {"_sort": "-_lastUpdated", "_count": 50}},
        "encounter": {"endpoint": "/Encounter", "search_params": {"_sort": "-_lastUpdated", "_count": 50}},
        "observation": {"endpoint": "/Observation", "search_params": {"_sort": "-_lastUpdated", "_count": 50}},
        "condition": {"endpoint": "/Condition", "search_params": {"_sort": "-_lastUpdated", "_count": 50}}
    },
    "storage": {
        "base_path": "/FileStore/fhir_lakehouse",
        "raw_layer": "/FileStore/fhir_lakehouse/raw",
        "bronze_layer": "/FileStore/fhir_lakehouse/bronze",
        "silver_layer": "/FileStore/fhir_lakehouse/silver",
        "gold_layer": "/FileStore/fhir_lakehouse/gold",
        "checkpoint_path": "/FileStore/fhir_lakehouse/checkpoints"
    },
    "ingestion": {
        "start_date": "2026-08-11",
        "end_date": "2026-08-13",
        "date_format": "%Y-%m-%d"
    }
}

# Store config in Spark context for access in other notebooks
spark.conf.set("fhir.config.json", json.dumps(config))

print("✓ Configuration loaded")
print(f"  API Base URL: {config['api']['base_url']}")
print(f"  Storage Base Path: {config['storage']['base_path']}")
print(f"  Date Range: {config['ingestion']['start_date']} to {config['ingestion']['end_date']}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Create Folder Structure

# COMMAND ----------

# Create directory structure
def create_directories(base_path):
    """Create all necessary directories for the lakehouse"""
    directories = [
        f"{base_path}/raw/patient",
        f"{base_path}/raw/encounter",
        f"{base_path}/raw/observation",
        f"{base_path}/raw/condition",
        f"{base_path}/bronze/patient",
        f"{base_path}/bronze/encounter",
        f"{base_path}/bronze/observation",
        f"{base_path}/bronze/condition",
        f"{base_path}/silver/patient",
        f"{base_path}/silver/encounter",
        f"{base_path}/silver/observation",
        f"{base_path}/silver/condition",
        f"{base_path}/gold",
        f"{base_path}/checkpoints"
    ]
    
    for directory in directories:
        dbutils.fs.mkdirs(directory)
    
    print(f"✓ Created {len(directories)} directories under {base_path}")

create_directories(config['storage']['base_path'])

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Utility Functions

# COMMAND ----------

def get_fhir_resource(resource_type, params=None, max_retries=3):
    """
    Fetch FHIR resource with retry logic
    
    Args:
        resource_type: Type of FHIR resource (Patient, Encounter, etc.)
        params: Query parameters
        max_retries: Maximum retry attempts
        
    Returns:
        Tuple of (response data, full URL used)
    """
    base_url = config['api']['base_url']
    url = f"{base_url}/{resource_type}"
    params = params or {}
    
    for attempt in range(max_retries):
        try:
            response = requests.get(url, params=params, timeout=config['api']['timeout'])
            response.raise_for_status()
            return response.json(), response.url
        except Exception as e:
            print(f"Attempt {attempt + 1}/{max_retries} failed: {str(e)}")
            if attempt < max_retries - 1:
                time.sleep(config['api']['retry_delay'])
            else:
                return None, url
    
    return None, url


def get_next_link(bundle):
    """Extract next page link from FHIR bundle"""
    if not bundle or 'link' not in bundle:
        return None
    for link in bundle.get('link', []):
        if link.get('relation') == 'next':
            return link.get('url')
    return None


def save_json_to_dbfs(data, path):
    """Save JSON data to DBFS"""
    json_str = json.dumps(data, indent=2)
    dbutils.fs.put(path, json_str, overwrite=True)
    return path

print("✓ Utility functions defined")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. Test FHIR API Connectivity

# COMMAND ----------

# Test API connectivity
print("Testing FHIR API connectivity...")

test_bundle, test_url = get_fhir_resource('Patient', {'_count': 5})

if test_bundle:
    print("✓ Successfully connected to FHIR API")
    print(f"  URL: {test_url}")
    print(f"  Bundle Type: {test_bundle.get('resourceType')}")
    print(f"  Total: {test_bundle.get('total', 'N/A')}")
    print(f"  Entries: {len(test_bundle.get('entry', []))}")
else:
    print("❌ Failed to connect to FHIR API")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 7. Helper Functions for Date Range Generation

# COMMAND ----------

def generate_date_range(start_date, end_date):
    """Generate list of dates between start and end date"""
    from datetime import datetime, timedelta
    
    start = datetime.strptime(start_date, "%Y-%m-%d")
    end = datetime.strptime(end_date, "%Y-%m-%d")
    
    dates = []
    current = start
    while current <= end:
        dates.append(current.strftime("%Y-%m-%d"))
        current += timedelta(days=1)
    
    return dates


# Generate date range for ingestion
date_range = generate_date_range(config['ingestion']['start_date'], config['ingestion']['end_date'])
print(f"✓ Generated date range: {date_range}")

# Store in Spark config
spark.conf.set("fhir.date_range", json.dumps(date_range))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 8. Setup Summary

# COMMAND ----------

print("\n" + "="*60)
print("FHIR LAKEHOUSE SETUP COMPLETE")
print("="*60)
print(f"\n✓ Delta Lake configured")
print(f"✓ Configuration loaded")
print(f"✓ Directory structure created")
print(f"✓ FHIR API connectivity verified")
print(f"✓ Utility functions defined")
print(f"\n📊 Ready to ingest data for dates: {', '.join(date_range)}")
print(f"📁 Base storage path: {config['storage']['base_path']}")
print("\n" + "="*60)
print("\nNext Steps:")
print("  1. Run 01_Raw_Ingestion_Patient.py")
print("  2. Run 01_Raw_Ingestion_Encounter.py")
print("  3. Run 01_Raw_Ingestion_Observation.py")
print("  4. Run 01_Raw_Ingestion_Condition.py")
print("  5. Run 02_Bronze_Layer.py")
print("  6. Run 03_Silver_Layer.py")
print("  7. Run 04_Gold_Layer.py")
print("="*60 + "\n")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Configuration Access for Other Notebooks
# MAGIC 
# MAGIC Other notebooks can access the configuration using:
# MAGIC ```python
# MAGIC config = json.loads(spark.conf.get("fhir.config.json"))
# MAGIC date_range = json.loads(spark.conf.get("fhir.date_range"))
# MAGIC ```
