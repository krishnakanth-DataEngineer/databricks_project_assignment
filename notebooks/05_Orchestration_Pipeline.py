# Databricks notebook source
# MAGIC %md
# MAGIC # Complete Pipeline Orchestration
# MAGIC 
# MAGIC This notebook orchestrates the entire FHIR data lakehouse pipeline:
# MAGIC 
# MAGIC 1. **Setup** - Initialize configuration
# MAGIC 2. **Raw Ingestion** - Fetch data from FHIR API (Patient → Encounter → Observation → Condition)
# MAGIC 3. **Bronze Layer** - Convert JSON to Delta tables
# MAGIC 4. **Silver Layer** - Clean data and apply SCD Type 2
# MAGIC 5. **Gold Layer** - Create analytics views
# MAGIC 
# MAGIC **Run this notebook to execute the complete end-to-end pipeline.**

# COMMAND ----------

# MAGIC %md
# MAGIC ## Configuration

# COMMAND ----------

from datetime import datetime
import json

# Pipeline configuration
pipeline_config = {
    "pipeline_name": "FHIR Lakehouse Pipeline",
    "pipeline_version": "1.0",
    "run_date": datetime.now().isoformat(),
    "steps": []
}

def log_step(step_name, status, details=None):
    """Log pipeline step execution"""
    step = {
        "step": step_name,
        "status": status,
        "timestamp": datetime.now().isoformat(),
        "details": details or {}
    }
    pipeline_config["steps"].append(step)
    
    status_icon = "✓" if status == "success" else "⚠" if status == "warning" else "❌"
    print(f"{status_icon} {step_name}: {status}")
    if details:
        for key, value in details.items():
            print(f"    {key}: {value}")

print("="*70)
print("FHIR LAKEHOUSE PIPELINE ORCHESTRATION")
print("="*70)
print(f"Start Time: {pipeline_config['run_date']}")
print("="*70)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 1: Setup and Configuration

# COMMAND ----------

print("\n" + "="*70)
print("STEP 1: SETUP AND CONFIGURATION")
print("="*70)

try:
    # Run setup notebook
    dbutils.notebook.run("./00_Setup_and_Config", timeout_seconds=300)
    
    # Verify configuration is available
    config = json.loads(spark.conf.get("fhir.config.json"))
    date_range = json.loads(spark.conf.get("fhir.date_range"))
    
    log_step("Setup and Configuration", "success", {
        "base_path": config['storage']['base_path'],
        "date_range": ", ".join(date_range),
        "api_url": config['api']['base_url']
    })
    
except Exception as e:
    log_step("Setup and Configuration", "failed", {"error": str(e)})
    raise

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 2: Raw Ingestion (All Resources)

# COMMAND ----------

print("\n" + "="*70)
print("STEP 2: RAW INGESTION")
print("="*70)

# List of ingestion notebooks in order (Patient first, others follow)
ingestion_notebooks = [
    ("01_Raw_Ingestion_Patient", "Patient"),
    ("01_Raw_Ingestion_Encounter", "Encounter"),
    ("01_Raw_Ingestion_Observation", "Observation"),
    ("01_Raw_Ingestion_Condition", "Condition")
]

ingestion_results = {}

for notebook, resource_name in ingestion_notebooks:
    print(f"\nIngesting {resource_name}...")
    try:
        result = dbutils.notebook.run(f"./{notebook}", timeout_seconds=600)
        ingestion_results[resource_name] = "success"
        log_step(f"Raw Ingestion - {resource_name}", "success")
    except Exception as e:
        ingestion_results[resource_name] = f"failed: {str(e)}"
        log_step(f"Raw Ingestion - {resource_name}", "failed", {"error": str(e)})
        # Continue with other resources even if one fails
        print(f"⚠ Warning: {resource_name} ingestion failed, continuing with others...")

print("\n--- Raw Ingestion Summary ---")
for resource, status in ingestion_results.items():
    status_icon = "✓" if status == "success" else "❌"
    print(f"  {status_icon} {resource}: {status}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 3: Bronze Layer Transformation

# COMMAND ----------

print("\n" + "="*70)
print("STEP 3: BRONZE LAYER TRANSFORMATION")
print("="*70)

try:
    result = dbutils.notebook.run("./02_Bronze_Layer", timeout_seconds=900)
    
    # Verify bronze tables
    resources = ["patient", "encounter", "observation", "condition"]
    bronze_counts = {}
    
    for resource in resources:
        try:
            bronze_path = f"{config['storage']['bronze_layer']}/{resource}"
            df = spark.read.format("delta").load(bronze_path)
            count = df.count()
            bronze_counts[resource] = count
        except:
            bronze_counts[resource] = 0
    
    log_step("Bronze Layer Transformation", "success", bronze_counts)
    
except Exception as e:
    log_step("Bronze Layer Transformation", "failed", {"error": str(e)})
    raise

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 4: Silver Layer (Cleaning + SCD Type 2)

# COMMAND ----------

print("\n" + "="*70)
print("STEP 4: SILVER LAYER PROCESSING")
print("="*70)

try:
    result = dbutils.notebook.run("./03_Silver_Layer", timeout_seconds=900)
    
    # Verify silver tables with SCD metrics
    silver_metrics = {}
    
    for resource in resources:
        try:
            silver_path = f"{config['storage']['silver_layer']}/{resource}"
            df = spark.read.format("delta").load(silver_path)
            
            from pyspark.sql import functions as F
            total = df.count()
            current = df.filter(F.col("is_current") == True).count()
            historical = total - current
            
            silver_metrics[resource] = {
                "total": total,
                "current": current,
                "historical": historical
            }
        except:
            silver_metrics[resource] = {"error": "table not found"}
    
    log_step("Silver Layer Processing", "success", {
        f"{r}_current": m.get("current", 0) 
        for r, m in silver_metrics.items() if isinstance(m, dict) and "current" in m
    })
    
except Exception as e:
    log_step("Silver Layer Processing", "failed", {"error": str(e)})
    raise

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 5: Gold Layer (Analytics Views)

# COMMAND ----------

print("\n" + "="*70)
print("STEP 5: GOLD LAYER ANALYTICS")
print("="*70)

try:
    result = dbutils.notebook.run("./04_Gold_Layer", timeout_seconds=900)
    
    # Verify gold tables
    gold_tables = [
        "patient_demographics",
        "patient_encounter_summary",
        "clinical_observations",
        "active_conditions",
        "patient_360_view"
    ]
    
    gold_counts = {}
    for table in gold_tables:
        try:
            gold_path = f"{config['storage']['gold_layer']}/{table}"
            df = spark.read.format("delta").load(gold_path)
            gold_counts[table] = df.count()
        except:
            gold_counts[table] = 0
    
    log_step("Gold Layer Analytics", "success", gold_counts)
    
except Exception as e:
    log_step("Gold Layer Analytics", "failed", {"error": str(e)})
    raise

# COMMAND ----------

# MAGIC %md
# MAGIC ## Pipeline Summary and Validation

# COMMAND ----------

print("\n" + "="*70)
print("PIPELINE EXECUTION SUMMARY")
print("="*70)

pipeline_config["end_time"] = datetime.now().isoformat()
pipeline_config["status"] = "completed"

# Display all steps
print("\n📋 Pipeline Steps:")
for idx, step in enumerate(pipeline_config["steps"], 1):
    status_icon = "✓" if step["status"] == "success" else "⚠" if step["status"] == "warning" else "❌"
    print(f"{idx}. {status_icon} {step['step']}: {step['status']}")

# Count successes and failures
success_count = sum(1 for s in pipeline_config["steps"] if s["status"] == "success")
total_steps = len(pipeline_config["steps"])

print(f"\n📊 Results: {success_count}/{total_steps} steps successful")
print(f"⏱ Start Time: {pipeline_config['run_date']}")
print(f"⏱ End Time: {pipeline_config['end_time']}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Data Quality Validation

# COMMAND ----------

print("\n" + "="*70)
print("DATA QUALITY VALIDATION")
print("="*70)

from pyspark.sql import functions as F

# Validate referential integrity
print("\n🔍 Referential Integrity Checks:")

try:
    # Load silver tables
    patient_df = spark.read.format("delta").load(f"{config['storage']['silver_layer']}/patient") \
        .filter(F.col("is_current") == True)
    encounter_df = spark.read.format("delta").load(f"{config['storage']['silver_layer']}/encounter") \
        .filter(F.col("is_current") == True)
    observation_df = spark.read.format("delta").load(f"{config['storage']['silver_layer']}/observation") \
        .filter(F.col("is_current") == True)
    condition_df = spark.read.format("delta").load(f"{config['storage']['silver_layer']}/condition") \
        .filter(F.col("is_current") == True)
    
    # Check Encounter -> Patient references
    encounter_orphans = encounter_df.join(
        patient_df.select("id"),
        encounter_df.patient_id == patient_df.id,
        "left_anti"
    ).count()
    
    print(f"  Encounters without valid Patient: {encounter_orphans}")
    
    # Check Observation -> Patient references
    observation_orphans = observation_df.filter(F.col("patient_id").isNotNull()).join(
        patient_df.select("id"),
        observation_df.patient_id == patient_df.id,
        "left_anti"
    ).count()
    
    print(f"  Observations without valid Patient: {observation_orphans}")
    
    # Check Condition -> Patient references
    condition_orphans = condition_df.filter(F.col("patient_id").isNotNull()).join(
        patient_df.select("id"),
        condition_df.patient_id == condition_df.id,
        "left_anti"
    ).count()
    
    print(f"  Conditions without valid Patient: {condition_orphans}")
    
    print("\n✓ Data quality validation complete")
    
except Exception as e:
    print(f"  ⚠ Validation error: {str(e)}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Save Pipeline Metadata

# COMMAND ----------

# Save pipeline execution log
try:
    log_path = f"{config['storage']['checkpoint_path']}/pipeline_execution_log"
    
    # Convert pipeline config to DataFrame
    log_df = spark.createDataFrame([pipeline_config])
    
    # Write to Delta
    log_df.write.format("delta").mode("append").save(log_path)
    
    print(f"\n✓ Pipeline execution log saved to {log_path}")
    
except Exception as e:
    print(f"\n⚠ Could not save pipeline log: {str(e)}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Final Status

# COMMAND ----------

print("\n" + "="*70)
print("🎉 PIPELINE EXECUTION COMPLETE!")
print("="*70)

if success_count == total_steps:
    print("\n✅ All steps completed successfully!")
else:
    print(f"\n⚠ {total_steps - success_count} step(s) had issues")

print("\n📁 Data Locations:")
print(f"  Raw Layer: {config['storage']['raw_layer']}")
print(f"  Bronze Layer: {config['storage']['bronze_layer']}")
print(f"  Silver Layer: {config['storage']['silver_layer']}")
print(f"  Gold Layer: {config['storage']['gold_layer']}")

print("\n📊 Available Analytics Tables:")
print("  - patient_demographics")
print("  - patient_encounter_summary")
print("  - clinical_observations")
print("  - active_conditions")
print("  - patient_360_view")

print("\n🔧 Next Steps:")
print("  - Query Gold layer tables for analytics")
print("  - Connect Power BI for visualization")
print("  - Schedule this notebook for automated runs")
print("  - Implement incremental updates")

print("\n" + "="*70)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Optional: Display Sample Analytics

# COMMAND ----------

# Display patient 360 view sample
print("\n📊 Sample Patient 360 View:")
patient_360_df = spark.read.format("delta").load(f"{config['storage']['gold_layer']}/patient_360_view")
patient_360_df.orderBy(F.desc("total_encounters")).limit(10).display()
