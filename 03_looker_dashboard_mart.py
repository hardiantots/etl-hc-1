from datetime import timedelta

from airflow import DAG
from airflow.providers.google.cloud.operators.bigquery import BigQueryInsertJobOperator
from airflow.providers.google.cloud.sensors.bigquery import BigQueryTableExistenceSensor
from airflow.utils.dates import days_ago

PROJECT_ID = "elt-project1-483705"
BQ_ANALYTICS_DATASET = "home_credit_analytics"
LOCATION = "asia-southeast2"

# Source table created by 02_data_transform.py
SRC_FEATURE_TABLE = f"{PROJECT_ID}.{BQ_ANALYTICS_DATASET}.application_train_features"

# Looker-ready tables (kept in analytics dataset for simplicity)
TBL_KPI_OVERVIEW = f"{PROJECT_ID}.{BQ_ANALYTICS_DATASET}.looker_kpi_overview"
TBL_SEGMENT_KPIS = f"{PROJECT_ID}.{BQ_ANALYTICS_DATASET}.looker_segment_kpis"
TBL_RISK_BUCKETS = f"{PROJECT_ID}.{BQ_ANALYTICS_DATASET}.looker_risk_buckets"

default_args = {
    "owner": "data-engineer",
    "start_date": days_ago(1),
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}

SQL_KPI_OVERVIEW = f"""
CREATE OR REPLACE TABLE `{TBL_KPI_OVERVIEW}` AS
WITH base AS (
  SELECT
    TARGET,
    AMT_CREDIT,
    AMT_ANNUITY,
    AMT_INCOME_TOTAL,
    YEARS_EMPLOYED,
    DAYS_LAST_PHONE_CHANGE,
    CNT_CHILDREN,
    CNT_FAM_MEMBERS,
    TOTAL_CREDITS,
    STATUS_BAD_DEBT,
    RATIO_DEBT_TO_CREDIT_MEAN,
    PREV_APP_COUNT,
    PREV_CONTRACT_STATUS_REFUSED_RATIO,
    EXT_SOURCE_2,
    EXT_SOURCE_3
  FROM `{SRC_FEATURE_TABLE}`
)
SELECT
  CURRENT_DATE() AS snapshot_date,
  COUNT(1) AS total_applications,
  SUM(CAST(TARGET AS INT64)) AS default_count,
  AVG(CAST(TARGET AS FLOAT64)) AS default_rate,

  AVG(AMT_CREDIT) AS avg_amt_credit,
  AVG(AMT_ANNUITY) AS avg_amt_annuity,
  AVG(AMT_INCOME_TOTAL) AS avg_amt_income,
  SAFE_DIVIDE(AVG(AMT_CREDIT), NULLIF(AVG(AMT_INCOME_TOTAL), 0)) AS avg_credit_to_income,

  -- Data quality / anomaly KPIs (aligned with notebook Q1)
  AVG(CASE WHEN AMT_INCOME_TOTAL <= 0 OR AMT_INCOME_TOTAL IS NULL THEN 1 ELSE 0 END) AS pct_income_invalid,
  AVG(CASE WHEN AMT_CREDIT <= 0 OR AMT_CREDIT IS NULL THEN 1 ELSE 0 END) AS pct_credit_invalid,
  AVG(CASE WHEN AMT_ANNUITY <= 0 OR AMT_ANNUITY IS NULL THEN 1 ELSE 0 END) AS pct_annuity_invalid,
  AVG(CASE WHEN YEARS_EMPLOYED IS NULL THEN 1 ELSE 0 END) AS pct_years_employed_missing,
  AVG(CASE WHEN SAFE_DIVIDE(AMT_CREDIT, NULLIF(AMT_INCOME_TOTAL, 0)) > 10 THEN 1 ELSE 0 END) AS pct_dti_gt_10,
  AVG(CASE WHEN SAFE_DIVIDE(AMT_ANNUITY, NULLIF(AMT_INCOME_TOTAL, 0)) > 0.8 THEN 1 ELSE 0 END) AS pct_payment_burden_gt_0_8,

  AVG(TOTAL_CREDITS) AS avg_bureau_total_credits,
  AVG(RATIO_DEBT_TO_CREDIT_MEAN) AS avg_bureau_debt_ratio,
  AVG(CASE WHEN STATUS_BAD_DEBT > 0 THEN 1 ELSE 0 END) AS pct_has_bureau_bad_debt,
  AVG(CASE WHEN TOTAL_CREDITS = 0 THEN 1 ELSE 0 END) AS pct_no_bureau_history,

  AVG(PREV_APP_COUNT) AS avg_prev_app_count,
  AVG(PREV_CONTRACT_STATUS_REFUSED_RATIO) AS avg_prev_refused_ratio,
  AVG(CASE WHEN PREV_APP_COUNT = 0 THEN 1 ELSE 0 END) AS pct_no_previous_applications,

  AVG(EXT_SOURCE_2) AS avg_ext_source_2,
  AVG(EXT_SOURCE_3) AS avg_ext_source_3
FROM base;
"""

SQL_SEGMENT_KPIS = f"""
CREATE OR REPLACE TABLE `{TBL_SEGMENT_KPIS}` AS
WITH base AS (
  SELECT
    TARGET,
    AMT_CREDIT,
    AMT_ANNUITY,
    AMT_INCOME_TOTAL,

    COALESCE(NAME_CONTRACT_TYPE, 'Unknown') AS NAME_CONTRACT_TYPE,
    COALESCE(NAME_INCOME_TYPE_GROUP, 'Other') AS NAME_INCOME_TYPE_GROUP,
    COALESCE(ORGANIZATION_TYPE_GROUP, 'Other/Unknown') AS ORGANIZATION_TYPE_GROUP,
    COALESCE(NAME_EDUCATION_TYPE, 'Unknown') AS NAME_EDUCATION_TYPE,
    COALESCE(NAME_FAMILY_STATUS, 'Unknown') AS NAME_FAMILY_STATUS,
    COALESCE(OCCUPATION_TYPE, 'Unknown') AS OCCUPATION_TYPE,
    COALESCE(CAST(FLAG_OWN_REALTY AS STRING), 'Unknown') AS FLAG_OWN_REALTY,
    COALESCE(CAST(REG_CITY_NOT_LIVE_CITY AS STRING), 'Unknown') AS REG_CITY_NOT_LIVE_CITY,
    COALESCE(CODE_GENDER, 'Unknown') AS CODE_GENDER,
    CAST(REGION_RATING_CLIENT AS STRING) AS REGION_RATING_CLIENT,

    SAFE_DIVIDE(-DAYS_BIRTH, 365.0) AS age_years,

    TOTAL_CREDITS,
    STATUS_BAD_DEBT,
    RATIO_DEBT_TO_CREDIT_MEAN,

    PREV_APP_COUNT,
    PREV_CONTRACT_STATUS_REFUSED_RATIO,

    EXT_SOURCE_2,
    EXT_SOURCE_3
  FROM `{SRC_FEATURE_TABLE}`
),
base_enriched AS (
  SELECT
    *,
    CASE
      WHEN age_years IS NULL THEN 'Unknown'
      WHEN age_years < 25 THEN '<25'
      WHEN age_years < 35 THEN '25-34'
      WHEN age_years < 45 THEN '35-44'
      WHEN age_years < 55 THEN '45-54'
      ELSE '55+'
    END AS AGE_BUCKET
  FROM base
),
unioned AS (
  SELECT
    'contract_type' AS segment_type,
    NAME_CONTRACT_TYPE AS segment_value,
    TARGET, AMT_CREDIT, AMT_ANNUITY, AMT_INCOME_TOTAL,
    TOTAL_CREDITS, STATUS_BAD_DEBT, RATIO_DEBT_TO_CREDIT_MEAN,
    PREV_APP_COUNT, PREV_CONTRACT_STATUS_REFUSED_RATIO,
    EXT_SOURCE_2, EXT_SOURCE_3
  FROM base_enriched

  UNION ALL
  SELECT
    'income_group' AS segment_type,
    NAME_INCOME_TYPE_GROUP AS segment_value,
    TARGET, AMT_CREDIT, AMT_ANNUITY, AMT_INCOME_TOTAL,
    TOTAL_CREDITS, STATUS_BAD_DEBT, RATIO_DEBT_TO_CREDIT_MEAN,
    PREV_APP_COUNT, PREV_CONTRACT_STATUS_REFUSED_RATIO,
    EXT_SOURCE_2, EXT_SOURCE_3
  FROM base_enriched

  UNION ALL
  SELECT
    'organization_group' AS segment_type,
    ORGANIZATION_TYPE_GROUP AS segment_value,
    TARGET, AMT_CREDIT, AMT_ANNUITY, AMT_INCOME_TOTAL,
    TOTAL_CREDITS, STATUS_BAD_DEBT, RATIO_DEBT_TO_CREDIT_MEAN,
    PREV_APP_COUNT, PREV_CONTRACT_STATUS_REFUSED_RATIO,
    EXT_SOURCE_2, EXT_SOURCE_3
  FROM base_enriched

  UNION ALL
  SELECT
    'education' AS segment_type,
    NAME_EDUCATION_TYPE AS segment_value,
    TARGET, AMT_CREDIT, AMT_ANNUITY, AMT_INCOME_TOTAL,
    TOTAL_CREDITS, STATUS_BAD_DEBT, RATIO_DEBT_TO_CREDIT_MEAN,
    PREV_APP_COUNT, PREV_CONTRACT_STATUS_REFUSED_RATIO,
    EXT_SOURCE_2, EXT_SOURCE_3
  FROM base_enriched

  UNION ALL
  SELECT
    'family_status' AS segment_type,
    NAME_FAMILY_STATUS AS segment_value,
    TARGET, AMT_CREDIT, AMT_ANNUITY, AMT_INCOME_TOTAL,
    TOTAL_CREDITS, STATUS_BAD_DEBT, RATIO_DEBT_TO_CREDIT_MEAN,
    PREV_APP_COUNT, PREV_CONTRACT_STATUS_REFUSED_RATIO,
    EXT_SOURCE_2, EXT_SOURCE_3
  FROM base_enriched

  UNION ALL
  SELECT
    'occupation' AS segment_type,
    OCCUPATION_TYPE AS segment_value,
    TARGET, AMT_CREDIT, AMT_ANNUITY, AMT_INCOME_TOTAL,
    TOTAL_CREDITS, STATUS_BAD_DEBT, RATIO_DEBT_TO_CREDIT_MEAN,
    PREV_APP_COUNT, PREV_CONTRACT_STATUS_REFUSED_RATIO,
    EXT_SOURCE_2, EXT_SOURCE_3
  FROM base_enriched

  UNION ALL
  SELECT
    'own_realty' AS segment_type,
    FLAG_OWN_REALTY AS segment_value,
    TARGET, AMT_CREDIT, AMT_ANNUITY, AMT_INCOME_TOTAL,
    TOTAL_CREDITS, STATUS_BAD_DEBT, RATIO_DEBT_TO_CREDIT_MEAN,
    PREV_APP_COUNT, PREV_CONTRACT_STATUS_REFUSED_RATIO,
    EXT_SOURCE_2, EXT_SOURCE_3
  FROM base_enriched

  UNION ALL
  SELECT
    'city_not_live' AS segment_type,
    REG_CITY_NOT_LIVE_CITY AS segment_value,
    TARGET, AMT_CREDIT, AMT_ANNUITY, AMT_INCOME_TOTAL,
    TOTAL_CREDITS, STATUS_BAD_DEBT, RATIO_DEBT_TO_CREDIT_MEAN,
    PREV_APP_COUNT, PREV_CONTRACT_STATUS_REFUSED_RATIO,
    EXT_SOURCE_2, EXT_SOURCE_3
  FROM base_enriched

  UNION ALL
  SELECT
    'gender' AS segment_type,
    CODE_GENDER AS segment_value,
    TARGET, AMT_CREDIT, AMT_ANNUITY, AMT_INCOME_TOTAL,
    TOTAL_CREDITS, STATUS_BAD_DEBT, RATIO_DEBT_TO_CREDIT_MEAN,
    PREV_APP_COUNT, PREV_CONTRACT_STATUS_REFUSED_RATIO,
    EXT_SOURCE_2, EXT_SOURCE_3
  FROM base_enriched

  UNION ALL
  SELECT
    'region_rating' AS segment_type,
    REGION_RATING_CLIENT AS segment_value,
    TARGET, AMT_CREDIT, AMT_ANNUITY, AMT_INCOME_TOTAL,
    TOTAL_CREDITS, STATUS_BAD_DEBT, RATIO_DEBT_TO_CREDIT_MEAN,
    PREV_APP_COUNT, PREV_CONTRACT_STATUS_REFUSED_RATIO,
    EXT_SOURCE_2, EXT_SOURCE_3
  FROM base_enriched

  UNION ALL
  SELECT
    'age_bucket' AS segment_type,
    AGE_BUCKET AS segment_value,
    TARGET, AMT_CREDIT, AMT_ANNUITY, AMT_INCOME_TOTAL,
    TOTAL_CREDITS, STATUS_BAD_DEBT, RATIO_DEBT_TO_CREDIT_MEAN,
    PREV_APP_COUNT, PREV_CONTRACT_STATUS_REFUSED_RATIO,
    EXT_SOURCE_2, EXT_SOURCE_3
  FROM base_enriched
)
SELECT
  segment_type,
  segment_value,
  COUNT(1) AS applications,
  AVG(CAST(TARGET AS FLOAT64)) AS default_rate,
  SUM(CAST(TARGET AS INT64)) AS default_count,

  AVG(AMT_CREDIT) AS avg_amt_credit,
  AVG(AMT_ANNUITY) AS avg_amt_annuity,
  AVG(AMT_INCOME_TOTAL) AS avg_amt_income,

  AVG(TOTAL_CREDITS) AS avg_bureau_total_credits,
  AVG(RATIO_DEBT_TO_CREDIT_MEAN) AS avg_bureau_debt_ratio,
  AVG(CASE WHEN STATUS_BAD_DEBT > 0 THEN 1 ELSE 0 END) AS pct_has_bureau_bad_debt,

  AVG(PREV_APP_COUNT) AS avg_prev_app_count,
  AVG(PREV_CONTRACT_STATUS_REFUSED_RATIO) AS avg_prev_refused_ratio,

  AVG(EXT_SOURCE_2) AS avg_ext_source_2,
  AVG(EXT_SOURCE_3) AS avg_ext_source_3
FROM unioned
GROUP BY segment_type, segment_value;
"""

SQL_RISK_BUCKETS = f"""
CREATE OR REPLACE TABLE `{TBL_RISK_BUCKETS}` AS
WITH base AS (
  SELECT
    TARGET,
    AMT_CREDIT,
    AMT_ANNUITY,
    AMT_INCOME_TOTAL,

    SAFE_DIVIDE(-DAYS_BIRTH, 365.0) AS age_years,

    YEARS_EMPLOYED,
    DAYS_LAST_PHONE_CHANGE,
    CNT_CHILDREN,
    CNT_FAM_MEMBERS,

    EXT_SOURCE_2,
    EXT_SOURCE_3,

    RATIO_DEBT_TO_CREDIT_MEAN,
    STATUS_BAD_DEBT,
    TOTAL_CREDITS,

    PREV_APP_COUNT,
    PREV_CONTRACT_STATUS_REFUSED_RATIO
  FROM `{SRC_FEATURE_TABLE}`
),
base_enriched AS (
  SELECT
    *,
    CASE
      WHEN age_years IS NULL THEN 'Unknown'
      WHEN age_years < 25 THEN '<25'
      WHEN age_years < 35 THEN '25-34'
      WHEN age_years < 45 THEN '35-44'
      WHEN age_years < 55 THEN '45-54'
      ELSE '55+'
    END AS AGE_BUCKET,

    CASE
      WHEN EXT_SOURCE_2 IS NULL THEN 'Unknown'
      WHEN EXT_SOURCE_2 < 0.2 THEN '0.0-0.2'
      WHEN EXT_SOURCE_2 < 0.4 THEN '0.2-0.4'
      WHEN EXT_SOURCE_2 < 0.6 THEN '0.4-0.6'
      WHEN EXT_SOURCE_2 < 0.8 THEN '0.6-0.8'
      ELSE '0.8-1.0'
    END AS EXT_SOURCE_2_BUCKET,

    CASE
      WHEN YEARS_EMPLOYED IS NULL THEN 'Unknown'
      WHEN YEARS_EMPLOYED < 0 THEN 'Unknown'
      WHEN YEARS_EMPLOYED < 2 THEN '0-2'
      WHEN YEARS_EMPLOYED < 5 THEN '2-5'
      WHEN YEARS_EMPLOYED < 10 THEN '5-10'
      ELSE '10+'
    END AS YEARS_EMPLOYED_BUCKET,

    CASE
      WHEN DAYS_LAST_PHONE_CHANGE IS NULL THEN 'Unknown'
      WHEN -DAYS_LAST_PHONE_CHANGE < 0 THEN 'Unknown'
      WHEN -DAYS_LAST_PHONE_CHANGE < 100 THEN '0-100'
      WHEN -DAYS_LAST_PHONE_CHANGE < 500 THEN '100-500'
      WHEN -DAYS_LAST_PHONE_CHANGE < 1000 THEN '500-1000'
      WHEN -DAYS_LAST_PHONE_CHANGE < 5000 THEN '1000-5000'
      ELSE '5000+'
    END AS DAYS_LAST_PHONE_CHANGE_BUCKET,

    CASE
      WHEN CNT_CHILDREN IS NULL THEN 'Unknown'
      WHEN CNT_CHILDREN = 0 THEN '0'
      WHEN CNT_CHILDREN = 1 THEN '1'
      WHEN CNT_CHILDREN = 2 THEN '2'
      WHEN CNT_CHILDREN = 3 THEN '3'
      ELSE '4+'
    END AS CNT_CHILDREN_BUCKET,

    CASE
      WHEN CNT_FAM_MEMBERS IS NULL THEN 'Unknown'
      WHEN CNT_FAM_MEMBERS < 1 THEN 'Unknown'
      WHEN CNT_FAM_MEMBERS < 2 THEN '1'
      WHEN CNT_FAM_MEMBERS < 3 THEN '2'
      WHEN CNT_FAM_MEMBERS < 4 THEN '3'
      WHEN CNT_FAM_MEMBERS < 5 THEN '4'
      ELSE '5+'
    END AS CNT_FAM_MEMBERS_BUCKET,

    CASE
      WHEN RATIO_DEBT_TO_CREDIT_MEAN IS NULL THEN 'Unknown'
      WHEN RATIO_DEBT_TO_CREDIT_MEAN = 0 THEN '0'
      WHEN RATIO_DEBT_TO_CREDIT_MEAN < 0.25 THEN '(0-0.25)'
      WHEN RATIO_DEBT_TO_CREDIT_MEAN < 0.5 THEN '[0.25-0.5)'
      WHEN RATIO_DEBT_TO_CREDIT_MEAN < 0.75 THEN '[0.5-0.75)'
      ELSE '>=0.75'
    END AS BUREAU_DEBT_RATIO_BUCKET,

    CASE
      WHEN PREV_CONTRACT_STATUS_REFUSED_RATIO IS NULL THEN 'Unknown'
      WHEN PREV_CONTRACT_STATUS_REFUSED_RATIO = 0 THEN '0'
      WHEN PREV_CONTRACT_STATUS_REFUSED_RATIO < 0.25 THEN '(0-0.25)'
      WHEN PREV_CONTRACT_STATUS_REFUSED_RATIO < 0.5 THEN '[0.25-0.5)'
      ELSE '>=0.5'
    END AS PREV_REFUSED_RATIO_BUCKET,

    CASE
      WHEN TOTAL_CREDITS = 0 THEN 'No bureau'
      WHEN STATUS_BAD_DEBT > 0 THEN 'Has bad debt'
      ELSE 'No bad debt'
    END AS BUREAU_BAD_DEBT_FLAG
  FROM base
),
unioned AS (
  SELECT 'age_bucket' AS bucket_type, AGE_BUCKET AS bucket_value, * EXCEPT(AGE_BUCKET)
  FROM base_enriched

  UNION ALL
  SELECT 'ext_source_2_bucket' AS bucket_type, EXT_SOURCE_2_BUCKET AS bucket_value, * EXCEPT(EXT_SOURCE_2_BUCKET)
  FROM base_enriched

  UNION ALL
  SELECT 'years_employed_bucket' AS bucket_type, YEARS_EMPLOYED_BUCKET AS bucket_value, * EXCEPT(YEARS_EMPLOYED_BUCKET)
  FROM base_enriched

  UNION ALL
  SELECT 'days_last_phone_change_bucket' AS bucket_type, DAYS_LAST_PHONE_CHANGE_BUCKET AS bucket_value, * EXCEPT(DAYS_LAST_PHONE_CHANGE_BUCKET)
  FROM base_enriched

  UNION ALL
  SELECT 'cnt_children_bucket' AS bucket_type, CNT_CHILDREN_BUCKET AS bucket_value, * EXCEPT(CNT_CHILDREN_BUCKET)
  FROM base_enriched

  UNION ALL
  SELECT 'cnt_fam_members_bucket' AS bucket_type, CNT_FAM_MEMBERS_BUCKET AS bucket_value, * EXCEPT(CNT_FAM_MEMBERS_BUCKET)
  FROM base_enriched

  UNION ALL
  SELECT 'bureau_debt_ratio_bucket' AS bucket_type, BUREAU_DEBT_RATIO_BUCKET AS bucket_value, * EXCEPT(BUREAU_DEBT_RATIO_BUCKET)
  FROM base_enriched

  UNION ALL
  SELECT 'prev_refused_ratio_bucket' AS bucket_type, PREV_REFUSED_RATIO_BUCKET AS bucket_value, * EXCEPT(PREV_REFUSED_RATIO_BUCKET)
  FROM base_enriched

  UNION ALL
  SELECT 'bureau_bad_debt_flag' AS bucket_type, BUREAU_BAD_DEBT_FLAG AS bucket_value, * EXCEPT(BUREAU_BAD_DEBT_FLAG)
  FROM base_enriched
)
SELECT
  bucket_type,
  bucket_value,
  COUNT(1) AS applications,
  AVG(CAST(TARGET AS FLOAT64)) AS default_rate,
  SUM(CAST(TARGET AS INT64)) AS default_count,
  AVG(AMT_CREDIT) AS avg_amt_credit,
  AVG(AMT_ANNUITY) AS avg_amt_annuity,
  AVG(AMT_INCOME_TOTAL) AS avg_amt_income
FROM unioned
GROUP BY bucket_type, bucket_value;
"""

with DAG(
    dag_id="03_home_credit_looker_mart",
    default_args=default_args,
    schedule_interval="@once",
    catchup=False,
    tags=["home_credit", "looker", "mart", "bigquery"],
    concurrency=2,
) as dag:
    wait_for_features = BigQueryTableExistenceSensor(
        task_id="wait_for_application_train_features",
        project_id=PROJECT_ID,
        dataset_id=BQ_ANALYTICS_DATASET,
        table_id="application_train_features",
        timeout=900,
        poke_interval=120,
        mode="reschedule",
    )

    bq_kpi_overview = BigQueryInsertJobOperator(
        task_id="bq_looker_kpi_overview",
        location=LOCATION,
        configuration={"query": {"query": SQL_KPI_OVERVIEW, "useLegacySql": False}},
    )

    bq_segment_kpis = BigQueryInsertJobOperator(
        task_id="bq_looker_segment_kpis",
        location=LOCATION,
        configuration={"query": {"query": SQL_SEGMENT_KPIS, "useLegacySql": False}},
    )

    bq_risk_buckets = BigQueryInsertJobOperator(
        task_id="bq_looker_risk_buckets",
        location=LOCATION,
        configuration={"query": {"query": SQL_RISK_BUCKETS, "useLegacySql": False}},
    )

    wait_for_features >> [bq_kpi_overview, bq_segment_kpis, bq_risk_buckets]
