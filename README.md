# FHIR API Data Ingestion & Analytics Project

## Project Overview
This project builds a data lakehouse using the Medallion Architecture pattern to ingest and analyze healthcare data from the HAPI FHIR API. The solution processes patient records, encounters, clinical observations, and medical conditions through multiple transformation layers.

### Architecture Layers
- **Raw Layer**: Stores original JSON responses from the API, organized by date
- **Bronze Layer**: Structured Delta tables with added metadata for tracking
- **Silver Layer**: Cleaned, deduplicated data with historical change tracking (SCD Type 2)
- **Gold Layer**: Business-ready analytics views for reporting

### Data Sources
The project ingests these FHIR resource types:
1. Patient - demographic and contact information
2. Encounter - hospital visits and appointments
3. Observation - clinical measurements and test results
4. Condition - diagnoses and health problems

## 🏗️ Project Structure

```
FHIR-DataLakehouse/
├── README.md                          # This file
├── requirements.txt                   # Python dependencies
├── config/
│   └── fhir_config.json              # API and storage configuration
├── notebooks/
│   ├── 00_Setup_and_Config.py        # Initial setup and utilities
│   ├── 01_Raw_Ingestion_Patient.py   # Patient API ingestion
│   ├── 01_Raw_Ingestion_Encounter.py # Encounter API ingestion
│   ├── 01_Raw_Ingestion_Observation.py # Observation API ingestion
│   ├── 01_Raw_Ingestion_Condition.py # Condition API ingestion
│   ├── 02_Bronze_Layer.py            # Raw to Bronze transformation
│   ├── 03_Silver_Layer.py            # Bronze to Silver transformation
│   ├── 04_Gold_Layer.py              # Silver to Gold analytics layer
│   └── 05_Orchestration_Pipeline.py  # Complete pipeline orchestration
├── utils/
│   ├── fhir_api_client.py            # FHIR API client with pagination
│   ├── delta_operations.py           # Delta table operations
│   ├── scd_type2.py                  # SCD Type 2 implementation
│   └── data_quality.py               # Data quality checks
└── docs/
    └── ARCHITECTURE.md                # Detailed architecture documentation
```
Getting Started

### What You Need
- Databricks workspace (Community Edition works fine)
- Python 3.8 or higher
- Internet access to reach the FHIR API at https://hapi.fhir.org/baseR4/

### Setup Steps

1. **Import into Databricks**
   - Log into your Databricks workspace
   - Import all notebooks from the notebooks folder
   - You can upload the utility files to workspace files section

2. **Configuration**
   - Check the config/fhir_config.json file
   - The default settings should work, but you can adjust storage paths and date ranges if needed

3. **Execution Order**
   Run the notebooks in this sequence:
   ```
   1. 00_Setup_and_Config.py          - initializes everything
   2. 01_Raw_Ingestion_Patient.py     - pulls patient data
   3. 01_Raw_Ingestion_Encounter.py   - pulls encounter data
   4. 01_Raw_Ingestion_Observation.py - pulls observation data
   5. 01_Raw_Ingestion_Condition.py   - pulls condition data
   6. 02_Bronze_Layer.py              - converts JSON to tables
   7. 03_Silver_Layer.py              - cleans and deduplicates
   8. 04_Gold_Layer.py                - builds analytics views
   9. 05_Orchestration_Pipeline.py   - runs everything end-to-end
   ```
   
   Or just run notebook 9 to execute the entire pipeline automatically.05_Orchestration_Pipeline.py   # Run full pipeline
   ```

## 📊 Data Flow

```
FHIR API (hapi.fhir.org)
    ↓
Raw Layer (JSON files bucketed by date)
    ↓
Bronze Layer (Delta tables with metadata)
   Key Features

### Incremental Data Loading
The pipeline uses pagination to handle large datasets efficiently. It processes data day by day (configured for 2-3 days in the assignment). There's a checkpoint system to track progress and resume if anything fails.

### Metadata Tracking
Every record includes tracking information:
- extraction_timestamp - when we got it from the API
- api_url_or_params - which endpoint we called
- ingestion_date - the date bucket for partitioning
- source_file - link back to the raw JSON file

### Historical Change Tracking (SCD Type 2)
This was one of the trickier parts. The system tracks how records change over time:
- valid_from and valid_to columns show when each version was active
- is_current flag marks the latest version
- Uses hash comparison to detect actual changes (not just new timestamps)

### Data Quality Checks
Basic validation throughout:
- Checking for missing required fields
- Removing duplicate records
- Making sure references are valid (like Encounters pointing to real Patients)
- Schema validation to catch bad data early

### 4. Data Quality
- Null value checks
- Duplicate detection
- Schema validation
- Referential integrity checks (Patient → Encounter → Observation/Condition)

## 📈 Storage Paths

Default storage structure in Databricks:
```
/FileStore/fhir_lakehouse/
├── raw/
│   ├── patient/2026-08-11/
│   ├── patient/2026-08-12/
│   ├── encounter/2026-08-11/
│   └── ...
├── bronze/
│   ├── patient/
│   ├── encounter/
│   ├── observation/
│   └── condition/
├── silver/
│   └── (cleaned tables)
└── gold/
    └── (analytics views)
```

## Testing

Each notebook has some basic tests built in to make sure things are working:
- Checks if the API is reachable
- Verifies data is actually being saved
- Validates transformations are producing expected results
- Runs data quality checks

You can see the test output as each notebook runs.

## Assignment Requirements Met

This implementation covers all the requirements:
- Data ingestion for 2-3 days with pagination working
- Full Medallion Architecture implemented (all 4 layers)
- Metadata columns added throughout
- SCD Type 2 for maintaining history
- Code is modular - functions and configs are reusable
- Pipeline orchestration notebook ties everything together
- Documentation included (this file and ARCHITECTURE.md)

## Troubleshooting

### API Issues
If you're getting timeout errors or rate limiting from the FHIR API:
- The config file has retry logic built in, but you might need to increase the delays
- Try reducing the page_size in the config
- The public FHIR server can be slow sometimes, just be patient

### Memory Problems
Databricks Community Edition has limited resources:
- If you run out of memory, try processing fewer pages at a time (reduce max_pages)
- Process one day at a time instead of multiple days
- Clear cache between runs if needed

### Delta Table Issues
Sometimes Delta tables act up:
```python
# Make sure these settings are in your spark config
spaResources & References

Here are some helpful links I used while building this:
- FHIR API docs: https://hapi.fhir.org/baseR4/swagger-ui/
- FHIR resource specs: https://www.hl7.org/fhir/resourcelist.html
- Delta Lake guides: https://docs.delta.io/latest/index.html
- Databricks documentation: https://docs.databricks.com/

## Future Improvements

Some things I thought about adding but didn't have time:
- Support for XML format (the API supports both JSON and XML)
- More FHIR resource types (Medication, Procedure, etc.)
- Real-time streaming instead of batch processing
- Automated data retention and cleanup
- More sophisticated error handling and recovery

## Notes

This was an interesting project! The SCD Type 2 implementation took some trial and error to get right. The FHIR API is pretty straightforward to work with, though the pagination can be a bit slow.

Feel free to reach out if you have questions about any part of the implementation

This project is for educational purposes only.

## 👤 Author

Created for learning FHIR API integration and Medallion Architecture lakehouse patterns.
