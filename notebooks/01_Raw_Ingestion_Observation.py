# Databricks notebook source
# MAGIC %md
# MAGIC # Raw Ingestion - Observation Resource
# MAGIC 
# MAGIC This notebook ingests Observation resources from the FHIR API into the Raw layer.
# MAGIC 
# MAGIC **Note:** Observations are clinical measurements linked to Patients and Encounters.

# COMMAND ----------

import requests
import json
from datetime import datetime
import time

config = json.loads(spark.conf.get("fhir.config.json"))
date_range = json.loads(spark.conf.get("fhir.date_range"))

print("✓ Configuration loaded")
print(f"  Resource: Observation")
print(f"  Date Range: {date_range}")

# COMMAND ----------

def get_fhir_resource_paginated(resource_type, params=None, max_pages=100):
    """Fetch FHIR resources with pagination"""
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
            time.sleep(0.5)
            
        except Exception as e:
            print(f"  Error on page {page_count + 1}: {str(e)}")
            break
    
    return all_bundles


def save_raw_data(bundles, resource_type, ingestion_date):
    """Save raw JSON bundles to DBFS"""
    raw_path = f"{config['storage']['raw_layer']}/{resource_type.lower()}/{ingestion_date}"
    dbutils.fs.mkdirs(raw_path)
    
    for idx, bundle in enumerate(bundles):
        file_path = f"{raw_path}/bundle_{idx + 1}.json"
        json_str = json.dumps(bundle, indent=2)
        dbutils.fs.put(file_path, json_str, overwrite=True)
    
    print(f"  ✓ Saved {len(bundles)} bundles to {raw_path}")
    return raw_path

# COMMAND ----------

print("="*60)
print("OBSERVATION RESOURCE INGESTION")
print("="*60)

resource_type = "Observation"
resource_config = config['resources']['observation']

ingestion_summary = []

for ingestion_date in date_range:
    print(f"\n📅 Ingesting data for {ingestion_date}...")
    
    params = resource_config['search_params'].copy()
    start_time = datetime.now()
    
    bundles = get_fhir_resource_paginated(
        resource_type,
        params,
        max_pages=config['api']['max_pages']
    )
    
    if bundles:
        total_resources = sum(len(bundle.get('entry', [])) for bundle in bundles)
        raw_path = save_raw_data(bundles, resource_type, ingestion_date)
        
        end_time = datetime.now()
        duration = (end_time - start_time).total_seconds()
        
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

if ingestion_summary:
    summary_df = spark.createDataFrame(ingestion_summary)
    metadata_path = f"{config['storage']['checkpoint_path']}/ingestion_metadata"
    summary_df.write.format("delta").mode("append").save(metadata_path)
    
    print("\n✓ Ingestion metadata saved")
    print("\n" + "="*60)
    print("INGESTION SUMMARY")
    print("="*60)
    summary_df.show(truncate=False)

# COMMAND ----------

# Verify raw data
print("\n📁 Raw Observation files:")
for date in date_range:
    raw_path = f"{config['storage']['raw_layer']}/observation/{date}"
    try:
        files = dbutils.fs.ls(raw_path)
        print(f"  {date}: {len(files)} files")
    except:
        print(f"  {date}: No files")

# COMMAND ----------

# Sample preview
if date_range:
    sample_date = date_range[0]
    sample_path = f"{config['storage']['raw_layer']}/observation/{sample_date}/bundle_1.json"
    
    try:
        json_content = dbutils.fs.head(sample_path, 5000)
        sample_bundle = json.loads(json_content)
        
        print(f"\n📄 Sample Observation Bundle from {sample_date}:")
        print(f"  Total: {sample_bundle.get('total', 'N/A')}")
        print(f"  Entries: {len(sample_bundle.get('entry', []))}")
        
        if sample_bundle.get('entry'):
            first_obs = sample_bundle['entry'][0]['resource']
            print(f"\n  Sample Observation:")
            print(f"    ID: {first_obs.get('id')}")
            print(f"    Status: {first_obs.get('status')}")
            
            # Show code
            if 'code' in first_obs:
                code = first_obs['code']
                if 'coding' in code and code['coding']:
                    print(f"    Code: {code['coding'][0].get('code')} - {code['coding'][0].get('display')}")
            
            # Show value
            if 'valueQuantity' in first_obs:
                val = first_obs['valueQuantity']
                print(f"    Value: {val.get('value')} {val.get('unit')}")
            
            # Show patient reference
            if 'subject' in first_obs:
                print(f"    Patient Ref: {first_obs['subject'].get('reference')}")
            
    except Exception as e:
        print(f"  ⚠ Could not load sample: {str(e)}")

# COMMAND ----------

# MAGIC %md
# MAGIC ✅ Observation data ingested  
# MAGIC **Next:** Run `01_Raw_Ingestion_Condition.py`
