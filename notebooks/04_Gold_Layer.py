# Databricks notebook source
# MAGIC %md
# MAGIC # Gold Layer - Analytics Views
# MAGIC 
# MAGIC This notebook creates analytics-ready views and aggregations from the Silver layer.
# MAGIC 
# MAGIC ## Gold Tables:
# MAGIC 1. **Patient Demographics** - Current patient information
# MAGIC 2. **Patient Encounter Summary** - Patient encounter history
# MAGIC 3. **Clinical Observations** - Key clinical measurements
# MAGIC 4. **Active Conditions** - Current patient conditions
# MAGIC 5. **Patient 360 View** - Comprehensive patient view

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.window import Window
import json

config = json.loads(spark.conf.get("fhir.config.json"))

print("✓ Gold Layer Analytics Processing")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Patient Demographics Table

# COMMAND ----------

print("="*60)
print("CREATING PATIENT DEMOGRAPHICS")
print("="*60)

silver_patient_path = f"{config['storage']['silver_layer']}/patient"
gold_path = f"{config['storage']['gold_layer']}"

# Read current patients only
patient_df = spark.read.format("delta").load(silver_patient_path) \
    .filter(F.col("is_current") == True)

# Create demographics table
demographics_df = patient_df.select(
    "id",
    "full_name",
    "family_name",
    "given_names",
    "gender",
    "birthDate",
    F.year(F.current_date()) - F.year(F.col("birthDate")).alias("age"),
    "city",
    "state",
    "country",
    "last_updated",
    "ingestion_date"
)

# Write to Gold layer
demographics_path = f"{gold_path}/patient_demographics"
demographics_df.write.format("delta").mode("overwrite").save(demographics_path)

print(f"✓ Patient Demographics created: {demographics_df.count()} records")

# Create temp view for SQL access
demographics_df.createOrReplaceTempView("patient_demographics")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Patient Encounter Summary

# COMMAND ----------

print("\n" + "="*60)
print("CREATING PATIENT ENCOUNTER SUMMARY")
print("="*60)

silver_encounter_path = f"{config['storage']['silver_layer']}/encounter"

encounter_df = spark.read.format("delta").load(silver_encounter_path) \
    .filter(F.col("is_current") == True)

# Create encounter summary
encounter_summary = encounter_df.groupBy("patient_id").agg(
    F.count("*").alias("total_encounters"),
    F.min("start_date").alias("first_encounter_date"),
    F.max("start_date").alias("last_encounter_date"),
    F.countDistinct("encounter_class").alias("distinct_encounter_types")
)

# Join with patient demographics
encounter_with_patient = encounter_summary.alias("e").join(
    demographics_df.alias("p"),
    F.col("e.patient_id") == F.col("p.id"),
    "left"
).select(
    "e.*",
    "p.full_name",
    "p.gender",
    "p.age"
)

# Write to Gold layer
encounter_summary_path = f"{gold_path}/patient_encounter_summary"
encounter_with_patient.write.format("delta").mode("overwrite").save(encounter_summary_path)

print(f"✓ Encounter Summary created: {encounter_with_patient.count()} patients")

encounter_with_patient.createOrReplaceTempView("patient_encounter_summary")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Clinical Observations Aggregated

# COMMAND ----------

print("\n" + "="*60)
print("CREATING CLINICAL OBSERVATIONS")
print("="*60)

silver_observation_path = f"{config['storage']['silver_layer']}/observation"

observation_df = spark.read.format("delta").load(silver_observation_path) \
    .filter(F.col("is_current") == True)

# Aggregate observations by patient and observation type
observation_agg = observation_df.groupBy(
    "patient_id",
    "observation_code",
    "observation_display",
    "value_unit"
).agg(
    F.count("*").alias("measurement_count"),
    F.avg("value_quantity").alias("avg_value"),
    F.min("value_quantity").alias("min_value"),
    F.max("value_quantity").alias("max_value"),
    F.max("effective_datetime").alias("last_measurement_date")
)

# Join with patient info
observation_with_patient = observation_agg.alias("o").join(
    demographics_df.alias("p").select("id", "full_name", "age", "gender"),
    F.col("o.patient_id") == F.col("p.id"),
    "left"
).select(
    "o.*",
    "p.full_name",
    "p.age",
    "p.gender"
)

# Write to Gold layer
observation_path = f"{gold_path}/clinical_observations"
observation_with_patient.write.format("delta").mode("overwrite").save(observation_path)

print(f"✓ Clinical Observations created: {observation_with_patient.count()} records")

observation_with_patient.createOrReplaceTempView("clinical_observations")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Active Conditions

# COMMAND ----------

print("\n" + "="*60)
print("CREATING ACTIVE CONDITIONS")
print("="*60)

silver_condition_path = f"{config['storage']['silver_layer']}/condition"

condition_df = spark.read.format("delta").load(silver_condition_path) \
    .filter(F.col("is_current") == True)

# Filter for active conditions
active_conditions = condition_df.filter(F.col("clinical_status") == "active")

# Join with patient info
conditions_with_patient = active_conditions.alias("c").join(
    demographics_df.alias("p").select("id", "full_name", "age", "gender"),
    F.col("c.patient_id") == F.col("p.id"),
    "left"
).select(
    "c.id",
    "c.patient_id",
    "p.full_name",
    "p.age",
    "p.gender",
    "c.condition_code",
    "c.condition_display",
    "c.clinical_status",
    "c.onset_datetime",
    "c.recorded_date",
    F.datediff(F.current_date(), F.col("c.onset_datetime")).alias("days_since_onset")
)

# Write to Gold layer
conditions_path = f"{gold_path}/active_conditions"
conditions_with_patient.write.format("delta").mode("overwrite").save(conditions_path)

print(f"✓ Active Conditions created: {conditions_with_patient.count()} records")

conditions_with_patient.createOrReplaceTempView("active_conditions")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Patient 360 View

# COMMAND ----------

print("\n" + "="*60)
print("CREATING PATIENT 360 VIEW")
print("="*60)

# Start with demographics
patient_360 = demographics_df.alias("p")

# Add encounter counts
encounter_counts = encounter_df.groupBy("patient_id").agg(
    F.count("*").alias("total_encounters"),
    F.max("start_date").alias("last_encounter_date")
)

patient_360 = patient_360.join(
    encounter_counts.alias("e"),
    F.col("p.id") == F.col("e.patient_id"),
    "left"
).select(
    "p.*",
    F.coalesce("e.total_encounters", F.lit(0)).alias("total_encounters"),
    "e.last_encounter_date"
)

# Add observation counts
observation_counts = observation_df.groupBy("patient_id").agg(
    F.count("*").alias("total_observations"),
    F.countDistinct("observation_code").alias("distinct_observation_types")
)

patient_360 = patient_360.alias("p360").join(
    observation_counts.alias("obs"),
    F.col("p360.id") == F.col("obs.patient_id"),
    "left"
).select(
    "p360.*",
    F.coalesce("obs.total_observations", F.lit(0)).alias("total_observations"),
    F.coalesce("obs.distinct_observation_types", F.lit(0)).alias("distinct_observation_types")
)

# Add condition counts
condition_counts = condition_df.filter(F.col("clinical_status") == "active") \
    .groupBy("patient_id").agg(
        F.count("*").alias("active_conditions_count")
    )

patient_360 = patient_360.alias("p360").join(
    condition_counts.alias("cond"),
    F.col("p360.id") == F.col("cond.patient_id"),
    "left"
).select(
    "p360.*",
    F.coalesce("cond.active_conditions_count", F.lit(0)).alias("active_conditions_count")
)

# Write to Gold layer
patient_360_path = f"{gold_path}/patient_360_view"
patient_360.write.format("delta").mode("overwrite").save(patient_360_path)

print(f"✓ Patient 360 View created: {patient_360.count()} patients")

patient_360.createOrReplaceTempView("patient_360_view")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Analytics Summary Statistics

# COMMAND ----------

print("\n" + "="*60)
print("ANALYTICS SUMMARY")
print("="*60)

# Patient statistics
print("\n📊 PATIENT DEMOGRAPHICS:")
demographics_df.groupBy("gender").count().show()
demographics_df.agg(
    F.avg("age").alias("avg_age"),
    F.min("age").alias("min_age"),
    F.max("age").alias("max_age")
).show()

# Encounter statistics
print("\n📊 ENCOUNTER STATISTICS:")
print(f"Total unique patients with encounters: {encounter_with_patient.count()}")
encounter_with_patient.select(
    F.avg("total_encounters").alias("avg_encounters_per_patient"),
    F.max("total_encounters").alias("max_encounters")
).show()

# Observation statistics
print("\n📊 OBSERVATION STATISTICS:")
print(f"Total observation types: {observation_with_patient.select('observation_code').distinct().count()}")
observation_with_patient.groupBy("observation_display") \
    .agg(F.sum("measurement_count").alias("total_measurements")) \
    .orderBy(F.desc("total_measurements")) \
    .show(10, truncate=False)

# Condition statistics
print("\n📊 ACTIVE CONDITIONS:")
print(f"Total patients with active conditions: {conditions_with_patient.select('patient_id').distinct().count()}")
conditions_with_patient.groupBy("condition_display") \
    .count() \
    .orderBy(F.desc("count")) \
    .show(10, truncate=False)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Sample Queries

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Top 10 Patients by Number of Encounters
# MAGIC SELECT 
# MAGIC   full_name,
# MAGIC   age,
# MAGIC   gender,
# MAGIC   total_encounters,
# MAGIC   last_encounter_date
# MAGIC FROM patient_360_view
# MAGIC ORDER BY total_encounters DESC
# MAGIC LIMIT 10

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Most Common Observations
# MAGIC SELECT 
# MAGIC   observation_display,
# MAGIC   COUNT(DISTINCT patient_id) as patient_count,
# MAGIC   SUM(measurement_count) as total_measurements,
# MAGIC   ROUND(AVG(avg_value), 2) as overall_avg_value,
# MAGIC   value_unit
# MAGIC FROM clinical_observations
# MAGIC WHERE value_unit IS NOT NULL
# MAGIC GROUP BY observation_display, value_unit
# MAGIC ORDER BY patient_count DESC
# MAGIC LIMIT 15

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Patients with Multiple Active Conditions
# MAGIC SELECT 
# MAGIC   full_name,
# MAGIC   age,
# MAGIC   gender,
# MAGIC   active_conditions_count,
# MAGIC   total_encounters,
# MAGIC   total_observations
# MAGIC FROM patient_360_view
# MAGIC WHERE active_conditions_count > 1
# MAGIC ORDER BY active_conditions_count DESC
# MAGIC LIMIT 10

# COMMAND ----------

# MAGIC %md
# MAGIC ## Verify All Gold Tables

# COMMAND ----------

print("\n" + "="*60)
print("GOLD LAYER VERIFICATION")
print("="*60)

gold_tables = [
    "patient_demographics",
    "patient_encounter_summary",
    "clinical_observations",
    "active_conditions",
    "patient_360_view"
]

for table in gold_tables:
    try:
        df = spark.read.format("delta").load(f"{gold_path}/{table}")
        print(f"\n✓ {table}:")
        print(f"  Records: {df.count()}")
        print(f"  Columns: {len(df.columns)}")
    except Exception as e:
        print(f"\n⚠ {table}: Error - {str(e)}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Summary
# MAGIC 
# MAGIC ✅ Gold Layer Complete!
# MAGIC 
# MAGIC ### Created Analytics Tables:
# MAGIC 1. **patient_demographics** - Current patient information
# MAGIC 2. **patient_encounter_summary** - Encounter history per patient
# MAGIC 3. **clinical_observations** - Aggregated clinical measurements
# MAGIC 4. **active_conditions** - Active patient conditions
# MAGIC 5. **patient_360_view** - Comprehensive patient overview
# MAGIC 
# MAGIC ### Available for:
# MAGIC - SQL queries
# MAGIC - Power BI reporting
# MAGIC - Further analytics
# MAGIC - Machine learning
# MAGIC 
# MAGIC **Next:** Run `05_Orchestration_Pipeline.py` to automate the full pipeline
