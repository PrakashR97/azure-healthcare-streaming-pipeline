
# Azure Healthcare Streaming Pipeline

An end-to-end, near-real-time healthcare data engineering project built using Azure Event Hubs, Azure Databricks, PySpark, Delta Lake, and Medallion Architecture.

This project demonstrates streaming ingestion, data transformation, business aggregations, data quality monitoring, automated workflows, failure notifications, and business intelligence dashboards.

## Project Architecture

```mermaid
flowchart TD
    A[Python Synthetic Healthcare Event Generator]
    B[Azure Event Hubs]
    C[Bronze Layer - Raw Events]
    D[Silver Layer - Cleaned Events]
    E[Gold Layer - Business Aggregations]
    F[Databricks Healthcare Dashboard]
    G[Data Quality Monitoring]
    H[Delta Audit Table]
    I[Email Failure Notifications]

    A --> B
    B --> C
    C --> D
    D --> E
    E --> F
    D --> G
    E --> G
    G --> H
    G --> I
```

## Technology Stack

| Technology | Purpose |
|---|---|
| Python | Synthetic healthcare event generation |
| Azure Event Hubs | Event streaming and ingestion |
| Azure Data Lake Storage Gen2 | Cloud data storage |
| Azure Databricks | Data processing platform |
| PySpark | Data transformation and aggregation |
| Spark Structured Streaming | Near-real-time processing |
| Delta Lake | Transactional data storage |
| Unity Catalog | Data governance and access control |
| Databricks Jobs | Workflow orchestration |
| Databricks AI/BI Dashboards | Business intelligence and visualization |
| GitHub | Source code version control |

## Repository Structure

```text
azure-healthcare-streaming-pipeline/
├── data_generator/
│   ├── simulate_patients.py
│   └── requirements.txt
├── notebooks/
│   ├── Bronze_Ingestion.py
│   ├── Silver_Transformation.py
│   ├── Gold_Aggregation.py
│   └── Healthcare_Data_Reconciliation.py
├── dashboards/
│   └── Healthcare_Dashboard.lvdash.json
├── README.md
└── .gitignore
```

## Synthetic Healthcare Event Generator

The Python event generator simulates healthcare events and sends them to Azure Event Hubs.

### Generated Event Schema

| Column | Data Type |
|---|---|
| event_id | String |
| patient_id | String |
| hospital_id | String |
| event_type | String |
| diagnosis_code | String |
| claim_amount | Double |
| event_timestamp | Timestamp-compatible string |

### Supported Event Types

- ADMISSION
- DISCHARGE
- TRANSFER

All generated healthcare records are synthetic and intended for demonstration purposes.

### Install Python Dependencies

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r data_generator/requirements.txt
```

### Configure Event Hub Authentication

Set the `EVENTHUB_CONNECTION_STRING` environment variable locally using your own Event Hub connection string.

For macOS users running Zsh, the following reads the connection string without displaying it on the screen:

```bash
read -rs 'EVENTHUB_CONNECTION_STRING?Event Hub connection string: '
export EVENTHUB_CONNECTION_STRING
printf '\n'
```

Never store actual connection strings, access keys or passwords in the source code.

### Run the Event Generator

```bash
python data_generator/simulate_patients.py
```

## Medallion Architecture

### Bronze Layer - Raw Data Ingestion

- Connects to Azure Event Hubs using the Kafka-compatible endpoint.
- Authenticates using Unity Catalog Service Credentials.
- Reads incoming events using Spark Structured Streaming.
- Converts Kafka event payloads into JSON strings.
- Stores raw events in Delta format.
- Maintains streaming checkpoints for recovery.

### Silver Layer - Data Transformation

- Parses raw JSON using a predefined schema.
- Performs data cleaning and validation.
- Validates mandatory identifiers.
- Validates claim amounts and healthcare event types.
- Produces cleaned healthcare records for downstream processing.
- Stores validated records in Delta Lake.

### Gold Layer - Business Aggregation

Creates three business summary tables:

| Table | Purpose |
|---|---|
| gold_hospital_summary | Hospital and event type analytics |
| gold_diagnosis_summary | Diagnosis-based analytics |
| gold_event_type_summary | Healthcare event distribution |

Business metrics include:

- Total healthcare events
- Unique patients within aggregation groups
- Total claim amount
- Average claim amount

Gold processing uses `foreachBatch()` to execute aggregation logic during streaming micro-batches.

## Data Quality Monitoring

The Healthcare Data Reconciliation notebook independently validates the Silver and Gold layers.

### Validation Rules

- Silver-to-Gold count reconciliation
- Missing event ID validation
- Missing patient ID validation
- Duplicate event ID detection
- Invalid claim amount validation
- Invalid event type validation

### Audit Logging

Validation results are stored in a Delta audit table:

```text
healthcare_audit.data_quality_audit
```

Audit records include:

- Unique audit ID
- Audit timestamp
- Silver record count
- Gold event count
- Count difference
- Data quality validation counts
- Reconciliation status
- Data quality status

Historical validation results are retained using append mode.

## Workflow Orchestration

### Healthcare Streaming Job

```text
JOB_HEALTHCARE_STREAMING_DEV
```

The job contains three concurrently running streaming tasks:

- Bronze_Ingestion
- Silver_Transformation
- Gold_Aggregation

The continuous job configuration supports restarting failed streaming workloads and resuming processing from existing checkpoints.

### Data Quality Monitoring Job

```text
JOB_HEALTHCARE_DQ_MONITOR_DEV
```

The monitoring job is scheduled to execute every 15 minutes.

It performs:

- Data reconciliation
- Data quality validation
- Audit logging
- Failure handling
- Email failure notifications

## Healthcare Analytics Dashboard

The project includes a Databricks AI/BI Dashboard for visualizing healthcare business metrics.

### Dashboard Visualizations

- KPI - Total Claim Amount
- KPI - Total Healthcare Events
- KPI - Unique Patients
- Bar Chart - Claims by Diagnosis
- Stacked Bar Chart - Hospital and Event Type
- Donut Chart - Event Type Distribution

### Dashboard Source File

```text
dashboards/Healthcare_Dashboard.lvdash.json
```

The dashboard definition contains visualization configurations, datasets, and underlying SQL queries.

### Import the Dashboard

1. Open Azure Databricks.
2. Navigate to Dashboards.
3. Select Import dashboard from file.
4. Upload the `.lvdash.json` file.
5. Configure the appropriate SQL warehouse.
6. Update catalog and schema references for your environment.
7. Verify all datasets and visualizations.
8. Publish the dashboard if required.

## Azure Resource Configuration

Configure the following resources before executing the project:

- Azure Event Hubs namespace
- Azure Event Hub
- ADLS Gen2 storage account
- Bronze, Silver and Gold storage containers
- Azure Databricks workspace
- Databricks compute
- Unity Catalog service credential
- Storage access permissions
- SQL warehouse

Replace all environment-specific placeholders in the notebooks and dashboard queries.

## Security and Best Practices

- No hardcoded authentication credentials in the repository.
- Unity Catalog Service Credentials for Event Hubs ingestion.
- Environment variables for local Python authentication.
- Checkpoint-based streaming recovery.
- Delta Lake audit logging.
- Automated monitoring and failure notifications.
- Synthetic healthcare data for demonstration.
- Git-based source control.

## Current Design Considerations

Gold aggregations recompute the complete Silver dataset during each processed micro-batch.

For larger production datasets, incremental aggregation would improve performance and reduce compute costs.

Temporary count mismatches may occur because Silver and Gold processing happen asynchronously.

Unique patient counts calculated within individual aggregation groups should not be summed to calculate a global distinct patient count.

## Future Enhancements

- Incremental Gold aggregations
- Version-based reconciliation
- Streaming backlog and latency monitoring
- CI/CD implementation
- Automated deployment across development, testing and production environments
- Performance and cost optimization
- Advanced data quality reporting

## Author

**Prakash R**

Azure Data Engineer

## Disclaimer

This project is developed for learning, demonstration, and portfolio purposes. It does not contain real patient information or confidential organizational data.
