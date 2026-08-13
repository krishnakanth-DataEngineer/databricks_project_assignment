# Databricks notebook source
# MAGIC %md
# MAGIC # Raw Ingestion - Patient Resource
# MAGIC 
# MAGIC This notebook ingests Patient resources from the FHIR API into the Raw layer.
# MAGIC 
# MAGIC ## Process:
# MAGIC 1. Load configuration
# MAGIC 2. Fetch Patient data with pagination
# MAGIC 3. Save raw JSON responses bucketed by date
# MAGIC 4. Track ingestion metadata

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Import and Setup

# COMMAND ----------

import requests
import json
from datetime import datetime
import time

# Load configuration from previous notebook
config = json.loads(spark.conf.get("fhir.config.json"))
date_range = json.loads(spark.conf.get("fhir.date_range"))

print("✓ Configuration loaded")
print(f"  Resource: Patient")
print(f"  Date Range: {date_range}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Ingestion Functions

# COMMAND ----------

def get_fhir_resource_paginated(resource_type, params=None, max_pages=100):
    """
    Fetch FHIR resources with pagination
    
    Args:
        resource_type: Type of FHIR resource
        params: Query parameters
        max_pages: Maximum number of pages to fetch
        
    Returns:
        List of bundles (one per page)
    """
    base_url = config['api']['base_url']
    url = f"{base_url}/{resource_type}"
    params = params or {}
    all_bundles = []
    page_count = 0
    
    while url and page_count < max_pages:
        print(f"  Fetching page {page_count + 1}...")
        
        try:
            if page_count == 0:
                response = requests.get(url, params=params, timeout=config['api']['timeout'])
            else:
                response = requests.get(url, timeout=config['api']['timeout'])
            
            response.raise_for_status()
            bundle = response.json()
            
            # Add metadata
            bundle['_metadata'] = {
                'extraction_timestamp': datetime.now().isoformat(),
                'api_url': response.url,
                'page_number': page_count + 1,
                'resource_type': resource_type
            }
            
            all_bundles.append(bundle)
            page_count += 1
            
            # Get next link
            next_url = None
            if 'link' in bundle:
                for link in bundle['link']:
                    if link.get('relation') == 'next':
                        next_url = link.get('url')
                        break
            
            if not next_url:
                print(f"  No more pages. Total pages: {page_count}")
                break
            
            url = next_url
            time.sleep(0.5)  # Be nice to the server
            
        except Exception as e:
            print(f"  Error on page {page_count + 1}: {str(e)}")
            break
    
    return all_bundles


def save_raw_data(bundles, resource_type, ingestion_date):
    """
    Save raw JSON bundles to DBFS
    
    Args:
        bundles: List of FHIR bundles
        resource_type: Type of resource
        ingestion_date: Date for bucketing
    """
    raw_path = f"{config['storage']['raw_layer']}/{resource_type.lower()}/{ingestion_date}"
    
    # Create directory
    dbutils.fs.mkdirs(raw_path)
    
    # Save each bundle
    for idx, bundle in enumerate(bundles):
        file_path = f"{raw_path}/bundle_{idx + 1}.json"
        json_str = json.dumps(bundle, indent=2)
        dbutils.fs.put(file_path, json_str, overwrite=True)
    
    print(f"  ✓ Saved {len(bundles)} bundles to {raw_path}")
    
    return raw_path

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Ingest Patient Data

# COMMAND ----------

print("="*60)
print("PATIENT RESOURCE INGESTION")
print("="*60)

resource_type = "Patient"
resource_config = config['resources']['patient']

ingestion_summary = []

for ingestion_date in date_range:
    print(f"\n📅 Ingesting data for {ingestion_date}...")
    
    # Prepare search parameters
    params = resource_config['search_params'].copy()
    # Note: For a real implementation with date filtering, you would add:
    # params['_lastUpdated'] = f"ge{ingestion_date}&_lastUpdated=le{ingestion_date}"
    
    start_time = datetime.now()
    
    # Fetch data
    bundles = get_fhir_resource_paginated(
        resource_type,
        params,
        max_pages=config['api']['max_pages']
    )
    
    if bundles:
        # Count total resources
        total_resources = sum(len(bundle.get('entry', [])) for bundle in bundles)
        
        # Save to raw layer
        raw_path = save_raw_data(bundles, resource_type, ingestion_date)
        
        end_time = datetime.now()
        duration = (end_time - start_time).total_seconds()
        
        # Track summary
        summary = {
            'date': ingestion_date,
            'resource_type': resource_type,
            'pages_fetched': len(bundles),
            'total_resources': total_resources,
            'raw_path': raw_path,
            'start_time': start_time.isoformat(),
            'end_time': end_time.isoformat(),
            'duration_seconds': duration
        }
        ingestion_summary.append(summary)
        
        print(f"  ✓ Ingested {total_resources} {resource_type} resources in {duration:.2f}s")
    else:
        print(f"  ⚠ No data fetched for {ingestion_date}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Save Ingestion Metadata

# COMMAND ----------

if ingestion_summary:
    # Convert summary to DataFrame
    summary_df = spark.createDataFrame(ingestion_summary)
    
    # Save metadata
    metadata_path = f"{config['storage']['checkpoint_path']}/ingestion_metadata"
    summary_df.write.format("delta").mode("append").save(metadata_path)
    
    print("\n✓ Ingestion metadata saved")
    print(f"  Path: {metadata_path}")
    
    # Display summary
    print("\n" + "="*60)
    print("INGESTION SUMMARY")
    print("="*60)
    summary_df.show(truncate=False)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Verify Raw Data

# COMMAND ----------

# List all raw files
print("\n📁 Raw Patient files:")
for date in date_range:
    raw_path = f"{config['storage']['raw_layer']}/patient/{date}"
    try:
        files = dbutils.fs.ls(raw_path)
        print(f"  {date}: {len(files)} files")
        for file in files:
            print(f"    - {file.name} ({file.size} bytes)")
    except Exception as e:
        print(f"  {date}: No files (Path may not exist)")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. Sample Data Preview

# COMMAND ----------

# Load and preview one bundle
if date_range:
    sample_date = date_range[0]
    sample_path = f"{config['storage']['raw_layer']}/patient/{sample_date}/bundle_1.json"
    
    try:
        json_content = dbutils.fs.head(sample_path, 5000)
        sample_bundle = json.loads(json_content)
        
        print(f"\n📄 Sample Patient Bundle from {sample_date}:")
        print(f"  Resource Type: {sample_bundle.get('resourceType')}")
        print(f"  Type: {sample_bundle.get('type')}")
        print(f"  Total: {sample_bundle.get('total', 'N/A')}")
        print(f"  Entries: {len(sample_bundle.get('entry', []))}")
        
        if sample_bundle.get('entry'):
            first_patient = sample_bundle['entry'][0]['resource']
            print(f"\n  Sample Patient:")
            print(f"    ID: {first_patient.get('id')}")
            print(f"    Resource Type: {first_patient.get('resourceType')}")
            if 'name' in first_patient and first_patient['name']:
                name = first_patient['name'][0]
                print(f"    Name: {name.get('given', [])} {name.get('family', '')}")
            print(f"    Gender: {first_patient.get('gender', 'N/A')}")
            
    except Exception as e:
        print(f"  ⚠ Could not load sample: {str(e)}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Summary
# MAGIC 
# MAGIC ✅ Patient data ingested into Raw layer  
# MAGIC ✅ Data bucketed by date  
# MAGIC ✅ Metadata tracked  
# MAGIC 
# MAGIC **Next Step:** Run `02_Bronze_Layer.py` to convert JSON to Delta tables
