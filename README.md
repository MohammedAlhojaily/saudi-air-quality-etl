# Saudi Air Quality ETL Pipeline

A daily Data Engineering pipeline that collects real air-quality data for major Saudi Arabian cities using the Open-Meteo Air Quality API.

The pipeline fetches hourly pollution data, transforms the API response, stores the data in Hadoop HDFS, processes it using Apache Hive, and orchestrates the complete workflow with Apache Airflow.

## Architecture

```text
Open-Meteo Air Quality API
            ↓
       Python Fetch
            ↓
         Raw JSON
            ↓
    Python Transformation
            ↓
           CSV
            ↓
      Hadoop HDFS
            ↓
   Hive raw_air_quality
            ↓
  Hive clean_air_quality
            ↓
city_air_quality_summary
            ↓
      Airflow DAG
```

## Technologies

- Apache Airflow
- Apache Hadoop HDFS
- Apache Hive
- Python
- Docker
- SQL
- Open-Meteo Air Quality API
- Parquet

## Cities

The pipeline currently collects hourly data for:

- Riyadh
- Jeddah
- Makkah
- Medina
- Dammam
- Khobar
- Abha
- Tabuk
- Taif
- Buraydah

## Air Quality Metrics

The pipeline processes:

- US AQI
- PM2.5
- PM10
- Carbon Monoxide (CO)
- Nitrogen Dioxide (NO2)
- Sulphur Dioxide (SO2)
- Ozone (O3)
- Dust

## Hive Tables

### raw_air_quality

Stores the hourly API data loaded from HDFS.

### clean_air_quality

Contains cleaned and typed hourly records stored in Parquet.

An AQI category is also generated:

- GOOD
- MODERATE
- UNHEALTHY_SENSITIVE
- UNHEALTHY
- VERY_UNHEALTHY
- HAZARDOUS

### city_air_quality_summary

Produces one daily row per city containing:

- Average AQI
- Maximum AQI
- Average PM2.5
- Average PM10
- Average CO
- Average NO2
- Average SO2
- Average ozone
- Average dust

## Airflow Workflow

```text
fetch_api
    ↓
transform_data
    ↓
upload_to_hdfs
    ↓
register_partition
    ↓
load_clean
    ↓
build_summary
    ↓
data_quality_check
```

The DAG runs daily and uses Airflow's execution date to create date-partitioned data in HDFS and Hive.

## Airflow DAG

![Airflow DAG](images/airflow-dag.png)

## Hive Output

![Hive Air Quality Summary](images/hive-summary.png)

## Data Source

Air-quality data is retrieved from the Open-Meteo Air Quality API.

The underlying air-quality information is modeled atmospheric data provided through the Copernicus Atmosphere Monitoring Service (CAMS).

## Data Engineering Concepts

This project demonstrates:

- REST API ingestion
- JSON processing
- Python ETL
- HDFS storage
- Date-based partitioning
- Hive external tables
- Parquet storage
- Data cleaning
- SQL aggregation
- Data quality validation
- Idempotent daily processing
- Airflow orchestration
- Dockerized big-data infrastructure
