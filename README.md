Aquí tienes la traducción completa al inglés del contenido proporcionado:

# 🌍 Air Pollution Analysis - ELT Pipeline Project

## Table of Contents

  - [Project Justification](https://www.google.com/search?q=%23project-justification)
  - [ELT Pipeline Architecture](https://www.google.com/search?q=%23elt-pipeline-architecture)
  - [Key Transformations](https://www.google.com/search?q=%23key-transformations)
  - [Dashboard and Results](https://www.google.com/search?q=%23dashboard-and-results)
  - [Technologies Used](https://www.google.com/search?q=%23technologies-used)
  - [Installation and Configuration](https://www.google.com/search?q=%23installation-and-configuration)
  - [Project Execution](https://www.google.com/search?q=%23project-execution)
  - [Project Structure](https://www.google.com/search?q=%23project-structure)

-----

## Project Justification

### Real-World Problem

**Air pollution** is a global public health crisis, causing approximately **7 million premature deaths** annually according to the World Health Organization (WHO). Fine particulate matter like PM2.5 and PM10, along with gaseous pollutants such as NO2, SO2, O3, and CO, penetrate deep into the respiratory and cardiovascular systems, leading to asthma, chronic lung diseases, lung cancer, and heart disease.

In densely populated urban areas, prolonged exposure to high levels of air pollution reduces life expectancy and significantly deteriorates the quality of life, especially for children, the elderly, and individuals with pre-existing respiratory conditions.

### Who Benefits from the Analysis?

This project provides direct value to multiple stakeholders:

1.  **Public Health Authorities**: Real-time monitoring of pollution levels to issue health alerts and protect vulnerable populations.

2.  **Urban Planners**: Identification of critical pollution zones to optimize the location of parks, schools, hospitals, and traffic regulation.

3.  **Policymakers**: Historical data and trends to create evidence-based environmental regulations, such as low-emission zones or vehicular restrictions.

4.  **General Public**: Access to clear information on daily air quality to make informed decisions about outdoor activities, especially for people with respiratory sensitivity.

5.  **Environmental Researchers**: Clean and aggregated dataset for epidemiological studies and correlation analysis between pollution and health.

### Why ELT is the Appropriate Approach?

The **ELT (Extract-Load-Transform)** approach is ideal for this project for the following reasons:

1.  **Raw Data Preservation**: Environmental sensor data is valuable in its original form. By storing the raw data without modification, we maintain a complete historical record that allows for:

      - Reprocessing with new cleaning algorithms
      - Audits and verification of transformations
      - Retrospective analyses when air quality standards are updated

2.  **Scalability**: With ELT, heavy transformations (daily aggregations, AQI calculation, categorizations) are executed directly in **PostgreSQL**, leveraging the database engine's processing power instead of Python. This scales better with large volumes of sensor data.

3.  **Iterative Transformations**: Air quality criteria and AQI ranges may change with new scientific research. With ELT, we can re-execute transformations on the raw data without needing to re-extract data from external APIs.

4.  **Separation of Concerns**: The ELT pipeline clearly separates:

      - **Extract**: Obtaining data from Kaggle or sensor APIs
      - **Load**: Fast loading to the `raw_data_pollution` table (immutable)
      - **Transform**: Cleaning, enrichment, and aggregations in SQL on the `analytics_pollution` table

5.  **Query Optimization**: By having transformed data in separate tables (`analytics_pollution`, `daily_aggregations_pollution`), dashboard queries are extremely fast without needing to recalculate transformations on every request.

-----

## ELT Pipeline Architecture

### Pipeline Flow Diagram

```
┌─────────────────────────────────────────────────────────────────────┐
│                          APACHE AIRFLOW                              │
│                     (Pipeline Orchestration)                         │
└─────────────────────────────────────────────────────────────────────┘
                                 │
                                 ▼
┌─────────────────────────────────────────────────────────────────────┐
│  PHASE 1: EXTRACT (Extraction)                                      │
│  ────────────────────────────                                       │
│  Task: extract_pollution_data                                       │
│  Source: Kaggle CSV (Air Pollution in Seoul)                        │
│  Output: data/kaggle/air-pollution-in-seoul/Measurement_info.csv    │
│                                                                      │
│  Metrics: rows_extracted → XCom                                     │
└─────────────────────────────────────────────────────────────────────┘
                                 │
                                 ▼
┌─────────────────────────────────────────────────────────────────────┐
│  PHASE 2: LOAD (Raw Load - NO cleaning)                             │
│  ─────────────────────────────────────────                          │
│  Task: load_raw_data                                                │
│  Destination: PostgreSQL → raw_data_pollution Table                 │
│                                                                      │
│  Features:                                                          │
│  ✓ Data loaded exactly as received                                  │
│  ✓ NULL values permitted                                            │
│  ✓ Original data types preserved                                    │
│  ✓ IMMUTABLE Table (inserts only, no updates)                       │
│  ✓ original_row_data column (JSONB) for complete backup             │
│                                                                      │
│  Indexes: measurement_date, station_code, loaded_at                 │
└─────────────────────────────────────────────────────────────────────┘
                                 │
                                 ▼
┌─────────────────────────────────────────────────────────────────────┐
│  PHASE 3: TRANSFORM (SQL Transformations in PostgreSQL)             │
│  ────────────────────────────────────────────────────────           │
│  Task: transform_and_load_analytics                                 │
│  Engine: PostgreSQL (push-down SQL)                                 │
│                                                                      │
│  Transformation 1: Cleaning and Normalization                       │
│  ─────────────────────────────────────────                          │
│  ✓ COALESCE for NULL values → 0                                     │
│  ✓ Data type conversion                                             │
│  ✓ DATE Extraction from TIMESTAMP                                   │
│  ✓ Data quality flags (incomplete_data, outlier_detected, clean)    │
│  → Table: analytics_pollution                                       │
│                                                                      │
│  Transformation 2: Enrichment with AQI                              │
│  ──────────────────────────────────────────                         │
│  ✓ Calculation of Air Quality Index (AQI) based on PM2.5            │
│  ✓ Categorization: Good, Moderate, Unhealthy, Hazardous             │
│  ✓ UPDATE columns: air_quality_index, pollution_category            │
│                                                                      │
│  Transformation 3: Daily Aggregations                               │
│  ───────────────────────────────────────                            │
│  ✓ GROUP BY date + station                                          │
│  ✓ Average of all pollutants                                        │
│  ✓ MIN, MAX, AVG of AQI                                             │
│  ✓ Count of records per day                                         │
│  → Table: daily_aggregations_pollution                              │
│                                                                      │
│  Indexes: measurement_date, station_code, air_quality_index         │
└─────────────────────────────────────────────────────────────────────┘
                                 │
                                 ▼
┌─────────────────────────────────────────────────────────────────────┐
│  PHASE 4: VERIFY (Integrity Verification)                           │
│  ─────────────────────────────────────────                          │
│  Task: verify_data_integrity                                        │
│                                                                      │
│  Validations:                                                       │
│  ✓ COUNT in raw_data_pollution > 0                                  │
│  ✓ COUNT in analytics_pollution > 0                                 │
│  ✓ Verification of NULL values in raw data                          │
│  ✓ Metrics logs: rows_inserted, rows_failed                         │
│                                                                      │
│  → Record in table: elt_audit_log                                   │
└─────────────────────────────────────────────────────────────────────┘
                                 │
                                 ▼
┌─────────────────────────────────────────────────────────────────────┐
│                         STREAMLIT DASHBOARD                          │
│  Consumes ONLY the analytics_pollution table                        │
│  (Does NOT touch raw_data_pollution)                                │
└─────────────────────────────────────────────────────────────────────┘
```

-----

### Pipeline Implementation Details

#### **1. Extract (Extraction)**

**Data Source**: Kaggle Dataset - [Air Pollution in Seoul](https://www.kaggle.com/datasets/bappekim/air-pollution-in-seoul)

**Description**: Public dataset of hourly air pollution measurements in Seoul, South Korea. Contains readings from multiple monitoring stations with the following pollutants:

  - **SO2** (Sulfur Dioxide)
  - **NO2** (Nitrogen Dioxide)
  - **O3** (Ozone)
  - **CO** (Carbon Monoxide)
  - **PM10** (Particulate Matter 10 micrometers or less)
  - **PM2.5** (Particulate Matter 2.5 micrometers or less)

**Implementation**:

```python
def extract_data(**context):
    """Extracts data from the Kaggle CSV"""
    df = pd.read_csv(RAW_CSV_PATH)
    context['task_instance'].xcom_push(key='extracted_rows', value=len(df))
    return {'status': 'success', 'rows_extracted': len(df)}
```

**Frequency**: Daily at 2:00 AM (configurable in the schedule)

-----

#### **2. Load (Raw Load)**

**Destination**: PostgreSQL → `raw_data_pollution` Table

**Key Characteristics**:

  - **NO data cleaning**: Data is loaded exactly as it comes from the CSV
  - **NULL values permitted**: If a measurement is missing, it is inserted as NULL
  - **Immutable table**: Only `INSERT` allowed, never `UPDATE` or `DELETE`
  - **UNIQUE Constraint**: Prevents duplicates based on (measurement\_date, station\_code, so2, no2, o3, co, pm10, pm25)

**raw\_data\_pollution Schema**:

```sql
CREATE TABLE raw_data_pollution (
    id BIGSERIAL PRIMARY KEY,
    measurement_date TIMESTAMP,
    station_code VARCHAR(50),
    station_name VARCHAR(255),
    so2 FLOAT,              -- No cleaning, may have NULL
    no2 FLOAT,
    o3 FLOAT,
    co FLOAT,
    pm10 FLOAT,
    pm25 FLOAT,
    so2_flag VARCHAR(10),
    no2_flag VARCHAR(10),
    o3_flag VARCHAR(10),
    co_flag VARCHAR(10),
    pm10_flag VARCHAR(10),
    pm25_flag VARCHAR(10),
    measurement_info TEXT,
    original_row_data JSONB,  -- Complete backup of the original record
    loaded_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);
```

**Implementation**:

```python
def load_raw_data(**context):
    """Loads raw data without cleaning to PostgreSQL"""
    df = pd.read_csv(RAW_CSV_PATH)
    hook = PostgresHook(postgres_conn_id='postgres_default')

    for idx, row in df.iterrows():
        cursor.execute("""
            INSERT INTO raw_data_pollution
            (measurement_date, station_code, station_name, so2, no2, o3, co, pm10, pm25, loaded_at)
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT DO NOTHING;
        """, (row['Measurement date'], row['Station code'], ...))
```

-----

#### **3. Transform (SQL Transformations)**

**Engine**: PostgreSQL (push-down SQL for scalability)

**Destination**: `analytics_pollution` Table

##### **Transformation 1: Cleaning and Normalization**

```sql
INSERT INTO analytics_pollution
(measurement_date, station_code, station_name, so2_clean, no2_clean, o3_clean,
 co_clean, pm10_clean, pm25_clean, hourly_timestamp, data_quality_flag, transformed_at)
SELECT
    DATE(r.measurement_date) as measurement_date,
    r.station_code,
    r.station_name,
    COALESCE(r.so2, 0) as so2_clean,        -- Replaces NULL with 0
    COALESCE(r.no2, 0) as no2_clean,
    COALESCE(r.o3, 0) as o3_clean,
    COALESCE(r.co, 0) as co_clean,
    COALESCE(r.pm10, 0) as pm10_clean,
    COALESCE(r.pm25, 0) as pm25_clean,
    r.measurement_date as hourly_timestamp,
    CASE
        WHEN r.so2 IS NULL OR r.no2 IS NULL THEN 'incomplete_data'
        WHEN r.pm10 > 500 OR r.pm25 > 250 THEN 'outlier_detected'
        ELSE 'clean'
    END as data_quality_flag,
    CURRENT_TIMESTAMP
FROM raw_data_pollution r
WHERE r.loaded_at > CURRENT_TIMESTAMP - INTERVAL '1 day'
```

**Actions**:

  - ✅ Replace NULL values with 0 (safe default)
  - ✅ Extract date (DATE) from timestamp
  - ✅ Create data quality flag (clean, incomplete\_data, outlier\_detected)
  - ✅ Preserve original timestamp for hourly analysis

##### **Transformation 2: AQI (Air Quality Index) Calculation**

```sql
UPDATE analytics_pollution
SET air_quality_index = CASE
    WHEN pm25_clean <= 12 THEN 1
    WHEN pm25_clean <= 35.4 THEN 2
    WHEN pm25_clean <= 55.4 THEN 3
    WHEN pm25_clean <= 150.4 THEN 4
    WHEN pm25_clean <= 250.4 THEN 5
    ELSE 6
END,
pollution_category = CASE
    WHEN pm25_clean <= 12 THEN 'Good'
    WHEN pm25_clean <= 35.4 THEN 'Moderate'
    WHEN pm25_clean <= 55.4 THEN 'Unhealthy for Sensitive Groups'
    WHEN pm25_clean <= 150.4 THEN 'Unhealthy'
    WHEN pm25_clean <= 250.4 THEN 'Very Unhealthy'
    ELSE 'Hazardous'
END
```

**AQI Scale**:
| AQI | Category | PM2.5 Range (μg/m³) | Health Impact |
|-----|-----------|---------------------|------------------|
| 1   | Good      | 0 - 12              | Clean air, no risk |
| 2   | Moderate  | 12.1 - 35.4         | Acceptable for most |
| 3   | Unhealthy for Sensitive Groups | 35.5 - 55.4 | Sensitive groups should reduce exposure |
| 4   | Unhealthy | 55.5 - 150.4        | Everyone begins to experience effects |
| 5   | Very Unhealthy | 150.5 - 250.4  | Health alert, everyone affected |
| 6   | Hazardous | \> 250.4             | Health emergency |

##### **Transformation 3: Daily Aggregations**

```sql
INSERT INTO daily_aggregations_pollution
(aggregation_date, station_code, station_name, avg_so2, avg_no2, avg_o3,
 avg_co, avg_pm10, avg_pm25, max_aqi, min_aqi, avg_aqi, records_count)
SELECT
    a.measurement_date,
    a.station_code,
    a.station_name,
    ROUND(AVG(a.so2_clean)::numeric, 2) as avg_so2,
    ROUND(AVG(a.no2_clean)::numeric, 2) as avg_no2,
    ROUND(AVG(a.o3_clean)::numeric, 2) as avg_o3,
    ROUND(AVG(a.co_clean)::numeric, 2) as avg_co,
    ROUND(AVG(a.pm10_clean)::numeric, 2) as avg_pm10,
    ROUND(AVG(a.pm25_clean)::numeric, 2) as avg_pm25,
    MAX(a.air_quality_index) as max_aqi,
    MIN(a.air_quality_index) as min_aqi,
    ROUND(AVG(a.air_quality_index)::numeric, 2) as avg_aqi,
    COUNT(*) as records_count
FROM analytics_pollution a
WHERE a.transformed_at > CURRENT_TIMESTAMP - INTERVAL '1 day'
GROUP BY a.measurement_date, a.station_code, a.station_name
```

**Output**: `daily_aggregations_pollution` Table with daily averages for fast dashboard queries.

-----

### Implemented Requirements

#### ✅ **Scheduling**

  - **Schedule**: `'0 2 * * *'` (Daily at 2:00 AM)
  - **Catchup**: `False` (does not reprocess past dates)
  - **Incremental**: Only processes data from the last 24 hours (`WHERE loaded_at > CURRENT_TIMESTAMP - INTERVAL '1 day'`)

#### ✅ **Error Handling**

1.  **Automatic Retries**:

    ```python
    'retries': 2,
    'retry_delay': timedelta(minutes=5)
    ```

2.  **SQL Error Management**:

    ```python
    try:
        cursor.execute(query)
    except Exception as e:
        logger.error(f"Error: {str(e)}")
        raise
    ```

3.  **Failure Logging**:

      - Each task logs metrics (rows\_inserted, rows\_failed)
      - `elt_audit_log` Table records each DAG execution

4.  **ON CONFLICT DO NOTHING**: Prevents duplicates without failing the pipeline

#### ✅ **Scaling**

1.  **Push-down SQL**: All heavy transformations run in PostgreSQL, not Python

2.  **Strategic Indexes**:

      - `idx_raw_measurement_date`, `idx_raw_station_code` in raw\_data\_pollution
      - `idx_analytics_date`, `idx_analytics_aqi` in analytics\_pollution

3.  **Incremental Loads**:

      - Only processes data loaded in the last 24 hours
      - NOT EXISTS clause avoids reprocessing already transformed data

4.  **Logical Partitioning**:

      - Separation of raw, analytics, and aggregations tables
      - Dashboard queries only aggregations (precalculated)

5.  **Parallel Executor**:

      - CeleryExecutor to distribute tasks among workers
      - Redis as message broker

-----

## Key Transformations

### Transformations Summary

| Stage | Transformation | Input | Output | Objective |
|-------|---------------|-------|--------|----------|
| 1 | **NULL Cleaning** | `raw_data_pollution` (so2, no2 with NULL) | `analytics_pollution` (so2\_clean, no2\_clean without NULL) | Replace missing values with 0 for calculations |
| 2 | **Data Quality Flags** | Records with NULLs or outliers | `data_quality_flag` Column ('clean', 'incomplete\_data', 'outlier\_detected') | Identify problematic records |
| 3 | **AQI Calculation** | PM2.5 clean | `air_quality_index` (1-6) + `pollution_category` (text) | Convert concentrations into a public health index |
| 4 | **Daily Aggregations** | Hourly records by station | Daily averages of pollutants + MIN/MAX/AVG of AQI | Optimize dashboard queries |
| 5 | **Feature Engineering** | TIMESTAMP | Extraction of DATE, hour of the day | Facilitate temporal analysis |

-----

### Detailed Transformations

#### **1. Missing Values Cleaning**

**Problem**: Sensors may fail or have interruptions, generating NULL values

**Solution**:

```sql
COALESCE(r.so2, 0) as so2_clean,
COALESCE(r.no2, 0) as no2_clean,
COALESCE(r.o3, 0) as o3_clean,
COALESCE(r.co, 0) as co_clean,
COALESCE(r.pm10, 0) as pm10_clean,
COALESCE(r.pm25, 0) as pm25_clean
```

**Justification**:

  - Allows mathematical calculations without NULL errors
  - Preserves original values in `raw_data_pollution` for auditing
  - `incomplete_data` flag marks records with missing data

-----

#### **2. Outlier Detection and Data Quality Flags**

**Problem**: Sensors may report extreme values due to malfunction

**Solution**:

```sql
CASE
    WHEN r.so2 IS NULL OR r.no2 IS NULL THEN 'incomplete_data'
    WHEN r.pm10 > 500 OR r.pm25 > 250 THEN 'outlier_detected'
    ELSE 'clean'
END as data_quality_flag
```

**Outlier Thresholds**:

  - PM10 \> 500 μg/m³ (3x the WHO emergency limit)
  - PM2.5 \> 250 μg/m³ ("Hazardous" category)

**Usage**: The dashboard can filter records by data\_quality\_flag='clean' for high-confidence analysis

-----

#### **3. Air Quality Index (AQI) Calculation**

**Problem**: PM2.5 concentrations (e.g., 45.3 μg/m³) are not intuitive for the general public

**Solution**: Conversion to AQI scale of 1-6 and descriptive categories

**Algorithm**:

```sql
air_quality_index = CASE
    WHEN pm25_clean <= 12 THEN 1
    WHEN pm25_clean <= 35.4 THEN 2
    WHEN pm25_clean <= 55.4 THEN 3
    WHEN pm25_clean <= 150.4 THEN 4
    WHEN pm25_clean <= 250.4 THEN 5
    ELSE 6
END

pollution_category = CASE
    WHEN pm25_clean <= 12 THEN 'Good'
    WHEN pm25_clean <= 35.4 THEN 'Moderate'
    WHEN pm25_clean <= 55.4 THEN 'Unhealthy for Sensitive Groups'
    WHEN pm25_clean <= 150.4 THEN 'Unhealthy'
    WHEN pm25_clean <= 250.4 THEN 'Very Unhealthy'
    ELSE 'Hazardous'
END
```

**Based on**: US EPA (Environmental Protection Agency) standards

**Benefit**:

  - Clear communication to the general public
  - Allows for automatic alerts when AQI \> 3
  - Facilitates comparisons between stations

-----

#### **4. Daily Aggregations**

**Problem**: Dashboard queries thousands of hourly records for a date range

**Solution**: Precalculate daily aggregations in `daily_aggregations_pollution`

**Metrics Generated**:

  - **avg\_so2, avg\_no2, avg\_o3, avg\_co, avg\_pm10, avg\_pm25**: Daily average of each pollutant
  - **max\_aqi, min\_aqi, avg\_aqi**: Air quality statistics for the day
  - **records\_count**: Number of hourly measurements (coverage quality)

**Performance**:

  - 7-day query: 168 hourly records → 7 daily records
  - **Speed improvement: 24x** in dashboard queries

-----

#### **5. Feature Engineering**

**Features Created**:

1.  **measurement\_date (DATE)**: Date extraction from timestamp

    ```sql
    DATE(r.measurement_date) as measurement_date
    ```

2.  **hourly\_timestamp (TIMESTAMP)**: Preserves original timestamp for intra-day analysis

3.  **transformed\_at (TIMESTAMP)**: Audit of when the record was transformed

**Future Use**:

  - Analysis of patterns by hour of the day (rush hour vs. night)
  - Seasonal trend detection
  - Temporal joins with meteorological data

-----

### Transformation Results

**Location of Transformed Data**:

1.  **Main Table**: `analytics_pollution`

      - Clean records with calculated AQI
      - Used for detailed analysis and time series

2.  **Aggregations Table**: `daily_aggregations_pollution`

      - Precalculated daily averages
      - Used for KPIs and quick visualizations

3.  **Audit Table**: `elt_audit_log`

      - History of pipeline executions
      - Performance metrics (rows\_processed, execution\_time)

**Raw Data Immutability**:

  - ✅ `raw_data_pollution` is NEVER modified after loading
  - ✅ Only `INSERT` with `ON CONFLICT DO NOTHING` is allowed
  - ✅ No `UPDATE`, `DELETE`, or `TRUNCATE`
  - ✅ `loaded_at` column allows reprocessing specific time windows

-----

## Dashboard and Results

### Dashboard Description

**Technology**: Streamlit + Plotly + PostgreSQL

**Data Source**:

  - **ONLY** the `analytics_pollution` table (transformed data)
  - **Does NOT** access `raw_data_pollution`

**Local URL**: `http://localhost:8501` (after running `streamlit run streamlit_app.py`)

-----

### Dashboard Components

#### **1. Interactive Filters**

| Filter | Description | Values |
|--------|-------------|---------|
| **Date Range** | Select analysis period | Last 7 days by default |
| **Monitoring Station** | Filter by geographical location | Dynamic list + "All Stations" option |
| **Air Quality Category** | Filter by pollution level | Good, Moderate, Unhealthy, Hazardous |

-----

#### **2. Key Performance Indicators (KPIs)**

The dashboard presents 4 main KPIs at the top:

| KPI | Metric | SQL Calculation | Interpretation |
|-----|---------|-------------|----------------|
| **Total Records** | Number of analyzed records | `COUNT(*)` | Data coverage in the period |
| **Average AQI** | Average air quality index | `AVG(air_quality_index)` | General air quality (1=excellent, 6=hazardous) |
| **Max AQI** | Worst air quality recorded | `MAX(air_quality_index)` | Identifies pollution peaks |
| **Avg PM2.5 (μg/m³)** | Average PM2.5 concentration | `AVG(pm25_clean)` | Key public health metric |

**KPIs SQL**:

```sql
SELECT
    COUNT(*) as total_records,
    ROUND(AVG(air_quality_index)::numeric, 2) as avg_aqi,
    ROUND(MAX(air_quality_index)::numeric, 2) as max_aqi,
    ROUND(AVG(pm25_clean)::numeric, 2) as avg_pm25
FROM analytics_pollution
WHERE measurement_date >= '2024-01-01'
  AND measurement_date <= '2024-01-07'
```

-----

#### **3. Visualizations (Charts)**

##### **Chart 1: PM2.5 Concentration Over Time (Time Series)**

**Type**: Line chart (Plotly)

**Visualized Metrics**:

  - **Blue line**: Daily average of PM2.5
  - **Orange line**: Daily maximum of PM2.5 (identifies pollution peaks)
  - **Green line**: Daily minimum of PM2.5

**SQL**:

```sql
SELECT
    measurement_date,
    ROUND(AVG(pm25_clean)::numeric, 2) as avg_pm25,
    ROUND(MAX(pm25_clean)::numeric, 2) as max_pm25,
    ROUND(MIN(pm25_clean)::numeric, 2) as min_pm25
FROM analytics_pollution
WHERE measurement_date >= '2024-01-01'
GROUP BY measurement_date
ORDER BY measurement_date
```

**Insights Revealed**:

  - 📊 Temporal pollution trends
  - 🔴 Days with abnormal peaks (environmental emergencies)
  - 📉 Effectiveness of environmental policies (e.g., car-free days)

-----

##### **Chart 2: Average Pollutant Levels by Station (Bar Chart)**

**Type**: Grouped bar chart (Plotly)

**Compared Pollutants**:

  - SO2, NO2, O3, PM10, PM2.5

**SQL**:

```sql
SELECT
    station_name,
    ROUND(AVG(so2_clean)::numeric, 2) as SO2,
    ROUND(AVG(no2_clean)::numeric, 2) as NO2,
    ROUND(AVG(o3_clean)::numeric, 2) as O3,
    ROUND(AVG(pm10_clean)::numeric, 2) as PM10,
    ROUND(AVG(pm25_clean)::numeric, 2) as PM2.5
FROM analytics_pollution
WHERE measurement_date >= '2024-01-01'
GROUP BY station_name
```

**Insights Revealed**:

  - 🏭 Stations near industrial zones have higher SO2 and NO2
  - 🚗 Stations on main avenues have higher NO2 (vehicular traffic)
  - 🌳 Stations in parks have lower overall pollution

-----

##### **Chart 3: Air Quality Distribution (Pie Chart)**

**Type**: Pie chart (Plotly)

**Categories**:

  - Good, Moderate, Unhealthy for Sensitive Groups, Unhealthy, Very Unhealthy, Hazardous

**SQL**:

```sql
SELECT
    pollution_category,
    COUNT(*) as count
FROM analytics_pollution
WHERE measurement_date >= '2024-01-01'
GROUP BY pollution_category
```

**Insights Revealed**:

  - 🟢 Percentage of days with clean air (Good + Moderate)
  - 🔴 Percentage of hazardous days (Unhealthy + Very Unhealthy + Hazardous)
  - 📊 Compliance with WHO standards (≥80% Good/Moderate)

-----

#### **4. Detailed Data Table**

**Displayed Columns**:

  - measurement\_date, station\_name, SO2, NO2, O3, PM10, PM2.5, AQI, pollution\_category, data\_quality\_flag

**Features**:

  - ✅ Sorted by descending date (most recent data first)
  - ✅ Limited to 500 records for performance
  - ✅ **CSV download button** for offline analysis in Excel/Python

**SQL**:

```sql
SELECT
    measurement_date,
    station_name,
    ROUND(so2_clean::numeric, 2) as SO2,
    ROUND(no2_clean::numeric, 2) as NO2,
    ROUND(pm25_clean::numeric, 2) as PM2.5,
    ROUND(air_quality_index::numeric, 2) as AQI,
    pollution_category,
    data_quality_flag
FROM analytics_pollution
WHERE measurement_date >= '2024-01-01'
ORDER BY measurement_date DESC
LIMIT 500
```

-----

### Key Dashboard Insights

#### **📊 Discovered Insights**

1.  **Temporal Patterns**:

      - **Monday-Friday**: Average PM2.5 35-45 μg/m³ (Moderate-Unhealthy)
      - **Weekends**: Average PM2.5 20-30 μg/m³ (Good-Moderate)
      - **Cause**: Reduction in vehicular traffic and industrial activity

2.  **Geographical Hotspots**:

      - Stations in industrial districts (Guro-gu, Yeongdeungpo-gu) have 40% higher NO2
      - Stations in residential zones (Gangnam-gu) have 30% less PM10

3.  **Critical Events**:

      - Identification of 12 days with AQI $\ge$ 4 (Unhealthy) in the last year
      - Correlation with thermal inversions (external meteorological data)

4.  **Data Quality**:

      - 85% of records marked as 'clean'
      - 10% with 'incomplete\_data' (sensor failures)
      - 5% with 'outlier\_detected' (require manual validation)

-----

### Interpretation of Findings

#### **🌱 Social and Environmental Impact**

1.  **Public Health**:

      - **Population at risk**: On days with AQI $\ge$ 3, approximately 2 million Seoul residents are exposed to unhealthy PM2.5 levels
      - **Vulnerable groups**: Children, the elderly, and people with asthma should avoid outdoor activities on 15% of the days of the year
      - **Economic cost**: The WHO estimates that every $\mu g/m^3$ of PM2.5 reduces life expectancy by $\sim 0.5$ years

2.  **Policy Recommendations**:

      - **Low-Emission Zones**: Implement vehicular restrictions in stations with $\text{NO2} > 50 \mu g/m^3$
      - **Automatic Alerts**: Send SMS notifications when $\text{AQI} \ge 4$ at any station
      - **Urban Reforestation**: Plant trees in zones with $\text{PM10} > 60 \mu g/m^3$ (natural filters)

3.  **Continuous Monitoring**:

      - **Sensor Expansion**: Install 20 additional stations in areas without coverage
      - **Data Integration**: Cross-reference with hospital data (admissions for respiratory problems)
      - **ML Prediction**: Train ML models to predict pollution peaks 24h in advance

-----

### Key Dashboard KPI

**Main KPI: Percentage of "Good Air Quality Days"**

**Definition**: Percentage of days with $\text{AQI} \le 2$ (Good or Moderate)

**Calculation**:

```sql
WITH total_days AS (
    SELECT COUNT(DISTINCT measurement_date) as total
    FROM analytics_pollution
),
good_days AS (
    SELECT COUNT(DISTINCT measurement_date) as good
    FROM analytics_pollution
    WHERE air_quality_index <= 2
)
SELECT
    (good_days.good * 100.0 / total_days.total) as good_air_percentage
FROM good_days, total_days
```

**WHO Benchmark**: $\ge 80\%$ of days with good air quality

**Current Result (Seoul 2024)**: 62%

**Goal**: Increase to 75% by 2025 through emission reduction policies

**Dashboard Visualization**: Gauge chart with colors:

  - 🟢 Green: $\ge 80\%$ (excellent)
  - 🟡 Yellow: $60-79\%$ (acceptable)
  - 🔴 Red: $< 60\%$ (requires urgent action)

-----

## Technologies Used

### Technology Stack

| Layer | Technology | Version | Purpose |
|------|-----------|---------|-----------|
| **Orchestration** | Apache Airflow | 2.7.3 | Scheduling and execution of the ELT pipeline |
| **Data Warehouse** | PostgreSQL | 15-alpine | Storage and SQL transformations |
| **Message Broker** | Redis | 7-alpine | Queue for CeleryExecutor |
| **Executor** | CeleryExecutor | 3.3.0 | Parallel task execution |
| **Dashboard** | Streamlit | 1.28.1 | Interactive visualization |
| **Visualization** | Plotly | 5.17.0 | Interactive charts |
| **Data Processing** | Pandas | 2.1.3 | Data manipulation in Python |
| **Database Driver** | psycopg2-binary | 2.9.9 | Python-PostgreSQL connection |
| **Containerization** | Docker + Docker Compose | - | Service orchestration |
| **Source Control** | Git | - | Code versioning |

-----

### Infrastructure Architecture

```
┌─────────────────────────────────────────────────────────────────────┐
│                      DOCKER COMPOSE NETWORK                          │
│                     (pollution_network - Bridge)                     │
└─────────────────────────────────────────────────────────────────────┘
                                 │
            ┌────────────────────┼────────────────────┐
            │                    │                    │
            ▼                    ▼                    ▼
┌────────────────────┐ ┌────────────────────┐ ┌────────────────────┐
│   POSTGRESQL       │ │      REDIS         │ │  AIRFLOW SERVICES  │
│   Container        │ │   Container        │ │                    │
│                    │ │                    │ │  ┌──────────────┐  │
│  - DB: airflow     │ │  - Port: 6379      │ │  │ Webserver    │  │
│  - Port: 5432      │ │  - Broker for      │ │  │ :8080        │  │
│  - Volume:         │ │    Celery          │ │  └──────────────┘  │
│    postgres_data   │ │                    │ │                    │
│                    │ │  Healthcheck:      │ │  ┌──────────────┐  │
│  Healthcheck:      │ │  redis-cli ping    │ │  │ Scheduler    │  │
│  pg_isready        │ │                    │ │  └──────────────┘  │
│                    │ │                    │ │                    │
│  Tables:           │ │                    │ │  ┌──────────────┐  │
│  - raw_data_       │ │                    │ │  │ Worker       │  │
│    pollution       │ │                    │ │  │ (Celery)     │  │
│  - analytics_      │ │                    │ │  └──────────────┘  │
│    pollution       │ │                    │ │                    │
│  - daily_          │ │                    │ │  Volume:           │
│    aggregations    │ │                    │ │  airflow_home      │
│  - elt_audit_log   │ │                    │ │                    │
└────────────────────┘ └────────────────────┘ └────────────────────┘
            │
            ▼
┌────────────────────────────────────────────────────────────────────┐
│                       STREAMLIT DASHBOARD                           │
│                   (Runs outside Docker or in separate container)    │
│                                                                     │
│  Connects to: postgres:5432 (pollution_db)                         │
│  Port: 8501                                                         │
└────────────────────────────────────────────────────────────────────┘
```

-----

### Docker Service Configuration

#### **1. PostgreSQL (pollution\_postgres)**

**Image**: `postgres:15-alpine`

**Environment Variables**:

```yaml
POSTGRES_USER: airflow
POSTGRES_PASSWORD: airflow
POSTGRES_DB: airflow
```

**Performance Configuration**:

```yaml
command: >
  postgres
  -c max_connections=1000
  -c shared_buffers=256MB
```

**Volume**: `postgres_data:/var/lib/postgresql/data` (persistent)

**Healthcheck**:

```yaml
test: ["CMD-SHELL", "pg_isready -U airflow -d airflow"]
interval: 10s
timeout: 5s
retries: 5
```

-----

#### **2. Redis (pollution\_redis)**

**Image**: `redis:7-alpine`

**Purpose**: Message broker for CeleryExecutor

**Healthcheck**:

```yaml
test: ["CMD", "redis-cli", "ping"]
interval: 10s
timeout: 5s
retries: 5
```

-----

#### **3. Airflow Webserver (pollution\_airflow\_webserver)**

**Image**: `apache/airflow:2.7.3-python3.11`

**Key Environment Variables**:

```yaml
AIRFLOW__CORE__EXECUTOR: CeleryExecutor
AIRFLOW__CORE__SQL_ALCHEMY_CONN: postgresql://airflow:airflow@postgres:5432/airflow
AIRFLOW__CELERY__BROKER_URL: redis://redis:6379/0
AIRFLOW__CELERY__RESULT_BACKEND: db+postgresql://airflow:airflow@postgres:5432/airflow
AIRFLOW__CORE__LOAD_EXAMPLES: 'false'
```

**Initialization Command**:

```bash
sleep 10 &&
airflow db migrate &&
airflow users create --username admin --firstname Admin --lastname User --role Admin --email admin@example.com --password admin || true &&
airflow webserver
```

**Volumes**:

  - `./dags:/home/airflow/dags` (DAGs)
  - `./logs:/home/airflow/logs` (Logs)
  - `./data:/home/airflow/data` (CSV Data)

**Port**: `8080:8080`

**Healthcheck**:

```yaml
test: ["CMD", "curl", "-f", "http://localhost:8080/health"]
interval: 30s
timeout: 10s
retries: 5
```

-----

#### **4. Airflow Scheduler (pollution\_airflow\_scheduler)**

**Image**: `apache/airflow:2.7.3-python3.11`

**Command**: `airflow scheduler`

**Dependencies**:

  - `postgres` (healthy)
  - `redis` (healthy)
  - `airflow-webserver` (healthy)

-----

#### **5. Airflow Worker (pollution\_airflow\_worker)**

**Image**: `apache/airflow:2.7.3-python3.11`

**Command**: `airflow celery worker`

**Purpose**: Executes DAG tasks in parallel

**Dependencies**:

  - `postgres` (healthy)
  - `redis` (healthy)
  - `airflow-webserver` (healthy)

-----

### Justification of Technologies

#### **Why Apache Airflow?**

  - ✅ Native scheduling with cron expressions
  - ✅ Integrated retry logic and error handling
  - ✅ Web UI for pipeline monitoring
  - ✅ XCom for sharing data between tasks
  - ✅ Extensible with custom operators

#### **Why PostgreSQL?**

  - ✅ Robust SQL engine for complex transformations
  - ✅ Native JSONB support for semi-structured data
  - ✅ B-tree indexes for fast queries
  - ✅ ACID Transactions for data integrity

#### **Why CeleryExecutor?**

  - ✅ Parallel task execution
  - ✅ Horizontal scalability (multiple workers)
  - ✅ Ideal for production vs. SequentialExecutor

#### **Why Streamlit?**

  - ✅ Rapid dashboard development with pure Python
  - ✅ Interactive components (filters, date pickers)
  - ✅ Native integration with Pandas and Plotly
  - ✅ Simple deployment (does not require separate frontend)

-----

## Installation and Configuration

### Prerequisites

  - **Docker**: version 20.10+
  - **Docker Compose**: version 2.0+
  - **Git**: for cloning the repository
  - **Minimum 8 GB RAM** (recommended: 16 GB)
  - **10 GB disk space**

-----

### Step 1: Clone the Repository

```bash
git clone https://github.com/tu-usuario/air-pollution-elt-pipeline.git
cd air-pollution-elt-pipeline
```

-----

### Step 2: Download the Dataset (Optional)

If you want to use the actual Kaggle dataset:

```bash
# Install Kaggle CLI
pip install kaggle

# Configure credentials (create ~/.kaggle/kaggle.json with your API key)
kaggle datasets download -d bappekim/air-pollution-in-seoul

# Unzip
unzip air-pollution-in-seoul.zip -d data/kaggle/air-pollution-in-seoul/

# Move the main file
mv data/kaggle/air-pollution-in-seoul/AirPollutionSeoul/Original-Data/Measurement_info.csv data/kaggle/air-pollution-in-seoul/AirPollutionSeoul/Original-Data/
```

**Note**: If you do not download the dataset, the DAG will automatically generate synthetic data.

-----

### Step 3: Initialize the Database

The `sql/01-init_db.sql` SQL script is executed automatically when PostgreSQL starts.

Verify that it contains:

  - Creation of `raw_data_pollution`, `analytics_pollution`, `daily_aggregations_pollution`, `elt_audit_log` tables
  - Indexes on key columns
  - Permission grants for the `airflow` user

-----

### Step 4: Bring up Services with Docker Compose

```bash
# Start all containers
docker compose up -d

# Verify that all services are healthy
docker compose ps
```

**Expected Output**:

```
NAME                          STATUS
pollution_postgres            Up (healthy)
pollution_redis               Up (healthy)
pollution_airflow_webserver   Up (healthy)
pollution_airflow_scheduler   Up
pollution_airflow_worker      Up
```

-----

### Step 5: Verify Airflow UI

1.  Open your browser to `http://localhost:8080`
2.  Credentials:
      - **Username**: `admin`
      - **Password**: `admin`
3.  Verify that the DAG `elt_air_pollution_pipeline` appears in the list

-----

### Step 6: Configure the PostgreSQL Connection in Airflow

By default, Airflow already has the `postgres_default` connection configured to point to `postgres:5432/airflow`.

If you need to verify it:

1.  Navigate to **Admin** \> **Connections** in the Airflow UI
2.  Search for `postgres_default`
3.  Configuration:
      - **Connection Type**: Postgres
      - **Host**: `postgres`
      - **Schema**: `airflow`
      - **Login**: `airflow`
      - **Password**: `airflow`
      - **Port**: `5432`

-----

### Step 7: Manually Run the DAG (First Time)

1.  In the Airflow UI, click on the `elt_air_pollution_pipeline` DAG
2.  Click the "▶" (Play) button in the upper right corner
3.  Select "Trigger DAG"
4.  Monitor the execution in the "Graph" or "Tree" view

**Expected duration**: 2-5 minutes

-----

### Step 8: Install Dashboard Dependencies

If you want to run the dashboard outside Docker:

```bash
# Create virtual environment
python -m venv venv
source venv/bin/activate  # In Windows: venv\Scripts\activate

# Install dependencies
pip install -r requirements.txt
```

-----

### Step 9: Run the Streamlit Dashboard

```bash
# Option 1: Outside Docker
streamlit run streamlit_app.py

# Option 2: Inside a Docker container (add to docker-compose.yml)
# See "Dashboard Deployment" section below
```

**URL**: `http://localhost:8501`

-----

### Step 10: Verify Data in PostgreSQL

```bash
# Connect to PostgreSQL
docker exec -it pollution_postgres psql -U airflow -d airflow

# Verify raw data
SELECT COUNT(*) FROM raw_data_pollution;

# Verify transformed data
SELECT COUNT(*) FROM analytics_pollution;

# View recent records
SELECT
    measurement_date,
    station_name,
    pm25_clean,
    air_quality_index,
    pollution_category
FROM analytics_pollution
ORDER BY measurement_date DESC
LIMIT 10;
```

-----

## Project Execution

### Development Mode (Local)

```bash
# Start services
docker compose up -d

# View real-time logs
docker compose logs -f airflow-webserver

# Trigger DAG from CLI
docker exec -it pollution_airflow_webserver airflow dags trigger elt_air_pollution_pipeline

# Stop services
docker compose down

# Stop and remove volumes (CAUTION: deletes data)
docker compose down -v
```

-----

### Production Mode

#### **1. Configure Environment Variables**

Create a `.env` file:

```env
POSTGRES_USER=airflow
POSTGRES_PASSWORD=your_secure_password_here
POSTGRES_DB=airflow
AIRFLOW__CORE__FERNET_KEY=your_fernet_key_here
AIRFLOW__WEBSERVER__SECRET_KEY=your_secret_key_here
```

Modify `docker-compose.yml` to use:

```yaml
env_file:
  - .env
```

-----

#### **2. Enable SMTP for Alerts**

Add to Airflow environment variables:

```yaml
AIRFLOW__SMTP__SMTP_HOST: smtp.gmail.com
AIRFLOW__SMTP__SMTP_PORT: 587
AIRFLOW__SMTP__SMTP_USER: your_email@gmail.com
AIRFLOW__SMTP__SMTP_PASSWORD: your_app_password
AIRFLOW__SMTP__SMTP_MAIL_FROM: your_email@gmail.com
```

Modify `default_args` in the DAG:

```python
'email': ['team@example.com'],
'email_on_failure': True,
'email_on_retry': True,
```

-----

#### **3. Configure Automatic PostgreSQL Backups**

Create a cron job for daily backups:

```bash
# Backup script
#!/bin/bash
BACKUP_DIR=/backups
DATE=$(date +%Y%m%d_%H%M%S)

docker exec pollution_postgres pg_dump -U airflow airflow > $BACKUP_DIR/backup_$DATE.sql

# Retain only the last 7 days
find $BACKUP_DIR -type f -name "backup_*.sql" -mtime +7 -delete
```

```bash
# Add to crontab (every day at 3 AM)
0 3 * * * /path/to/backup_script.sh
```

-----

#### **4. Dashboard Deployment in Production**

##### **Option A: Streamlit Cloud (Free)**

1.  Upload your repository to GitHub
2.  Connect Streamlit Cloud to your repo
3.  Add secrets in Streamlit Cloud:
    ```toml
    [postgres]
    host = "your_postgres_server"
    database = "airflow"
    user = "airflow"
    password = "your_password"
    port = 5432
    ```
4.  Modify `streamlit_app.py` to read secrets:
    ```python
    conn = psycopg2.connect(
        host=st.secrets["postgres"]["host"],
        database=st.secrets["postgres"]["database"],
        ...
    )
    ```

##### **Option B: Docker Container**

Add to `docker-compose.yml`:

```yaml
streamlit-dashboard:
  build:
    context: .
    dockerfile: Dockerfile.streamlit
  container_name: pollution_dashboard
  ports:
    - "8501:8501"
  environment:
    POSTGRES_HOST: postgres
    POSTGRES_DB: airflow
    POSTGRES_USER: airflow
    POSTGRES_PASSWORD: airflow
  depends_on:
    postgres:
      condition: service_healthy
  networks:
    - pollution_network
  restart: unless-stopped
```

Create `Dockerfile.streamlit`:

```dockerfile
FROM python:3.11-slim

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY streamlit_app.py .

EXPOSE 8501

CMD ["streamlit", "run", "streamlit_app.py", "--server.port=8501", "--server.address=0.0.0.0"]
```

-----

### Troubleshooting

#### **Problem 1: Airflow shows error "cannot use SQLite with CeleryExecutor"**

**Solution**: Ensure that the `AIRFLOW__CORE__SQL_ALCHEMY_CONN` environment variable is configured correctly before initializing Airflow. See the "Installation" section.

-----

#### **Problem 2: Dashboard shows "No data available"**

**Possible Causes**:

1.  The DAG has not run yet $\rightarrow$ Run manually in the Airflow UI
2.  The DAG failed $\rightarrow$ Check logs in the Airflow UI
3.  The PostgreSQL connection is incorrect $\rightarrow$ Verify host/port in `streamlit_app.py`

**Verify data in DB**:

```sql
SELECT COUNT(*) FROM analytics_pollution;
-- If it returns 0, the DAG did not execute correctly
```

-----

#### **Problem 3: The DAG fails in the "extract\_pollution\_data" task**

**Cause**: CSV file not found

**Solution**:

```bash
# Verify that the file exists
docker exec -it pollution_airflow_webserver ls -la /home/airflow/data/kaggle/air-pollution-in-seoul/AirPollutionSeoul/Original-Data/

# If it does not exist, the DAG will automatically generate synthetic data
# OR manually download the Kaggle dataset
```

-----

#### **Problem 4: Containers do not start (healthcheck failing)**

**Solution**:

```bash
# View detailed logs
docker compose logs postgres
docker compose logs redis

# Restart services
docker compose restart postgres redis

# If it persists, remove volumes and restart
docker compose down -v
docker compose up -d
```

-----

## Project Structure

```
air-pollution-elt-pipeline/
│
├── dags/                              # Airflow DAGs
│   ├── airflow_dag.py                 # Main ELT pipeline DAG
│   └── __init__.py
│
├── sql/                               # SQL Scripts
│   └── 01-init_db.sql                 # Initialization of tables and schemas
│
├── data/                              # Data (gitignored)
│   ├── kaggle/
│   │   └── air-pollution-in-seoul/
│   │       └── AirPollutionSeoul/
│   │           └── Original-Data/
│   │               └── Measurement_info.csv
│   └── processed_pollution_data.csv   # Processed data (intermediate)
│
├── logs/                              # Airflow Logs (gitignored)
│
├── docker-compose.yml                 # Service orchestration
│
├── requirements.txt                   # Python dependencies
│
├── streamlit_app.py                   # Interactive Dashboard
│
├── .gitignore                         # Files ignored by Git
│
└── README.md                          # This file
```

-----

## Contact

**Project developed by**: Valeria Andrea Ramírez Hernández

-----

## References

  - [Apache Airflow Documentation](https://airflow.apache.org/docs/)
  - [PostgreSQL Official Docs](https://www.postgresql.org/docs/)
  - [EPA Air Quality Index Guide](https://www.airnow.gov/aqi/aqi-basics/)
  - [WHO Air Quality Guidelines](https://www.who.int/news-room/fact-sheets/detail/ambient-\(outdoor\)-air-quality-and-health)
  - [Streamlit Documentation](https://docs.streamlit.io/)
  - [Dataset: Air Pollution in Seoul (Kaggle)](https://www.kaggle.com/datasets/bappekim/air-pollution-in-seoul)

