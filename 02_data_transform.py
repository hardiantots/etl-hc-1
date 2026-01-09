from datetime import timedelta
from airflow import DAG
from airflow.utils.dates import days_ago
from airflow.providers.google.cloud.operators.bigquery import BigQueryInsertJobOperator
from airflow.providers.google.cloud.sensors.bigquery import BigQueryTableExistenceSensor

PROJECT_ID = "elt-project1-483705"
BQ_RAW_DATASET = "home_credit_raw"
BQ_ANALYTICS_DATASET = "home_credit_analytics"
LOCATION = "asia-southeast2"

default_args = {
    "owner": "data-engineer",
    "start_date": days_ago(1),
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}

SQL_CREATE_ANALYTICS_DATASET = f"""
CREATE SCHEMA IF NOT EXISTS `{PROJECT_ID}.{BQ_ANALYTICS_DATASET}`
OPTIONS(location=\"{LOCATION}\");
"""

SQL_BUREAU_CLEAN = f"""
CREATE OR REPLACE TABLE `{PROJECT_ID}.{BQ_ANALYTICS_DATASET}.bureau_clean` AS
WITH med AS (
  SELECT
    APPROX_QUANTILES(DAYS_CREDIT_ENDDATE, 2)[OFFSET(1)] AS median_enddate
  FROM `{PROJECT_ID}.{BQ_RAW_DATASET}.bureau`
)
SELECT
  b.SK_ID_CURR,
  b.CREDIT_ACTIVE,
  b.CREDIT_TYPE,
  b.AMT_CREDIT_SUM,
  IFNULL(b.AMT_CREDIT_SUM_DEBT, 0) AS AMT_CREDIT_SUM_DEBT,
  IFNULL(b.AMT_CREDIT_SUM_OVERDUE, 0) AS AMT_CREDIT_SUM_OVERDUE,
  IFNULL(b.AMT_CREDIT_SUM_LIMIT, 0) AS AMT_CREDIT_SUM_LIMIT,
  b.DAYS_CREDIT,
  IFNULL(b.DAYS_CREDIT_ENDDATE, med.median_enddate) AS DAYS_CREDIT_ENDDATE,
  IFNULL(b.DAYS_ENDDATE_FACT, 0) AS DAYS_ENDDATE_FACT,
  SAFE_DIVIDE(IFNULL(b.AMT_CREDIT_SUM_DEBT, 0), NULLIF(b.AMT_CREDIT_SUM, 0)) AS RATIO_DEBT_TO_CREDIT,
  CASE
    WHEN b.CREDIT_TYPE IN ('Consumer credit','Credit card','Cash loan (non-earmarked)','Microloan') THEN 'Retail'
    WHEN b.CREDIT_TYPE IN ('Car loan','Mortgage','Real estate loan') THEN 'Asset'
    WHEN b.CREDIT_TYPE IN ('Loan for business development','Loan for working capital replenishment',
                           'Loan for purchase of shares (margin lending)','Loan for the purchase of equipment') THEN 'Business'
    ELSE 'Other'
  END AS CREDIT_GROUP
FROM `{PROJECT_ID}.{BQ_RAW_DATASET}.bureau` b
CROSS JOIN med;
"""

SQL_BUREAU_ACTIVE_AGG = f"""
CREATE OR REPLACE TABLE `{PROJECT_ID}.{BQ_ANALYTICS_DATASET}.bureau_active_agg` AS
SELECT
  SK_ID_CURR,
  SUM(CASE WHEN CREDIT_ACTIVE = 'Active' THEN 1 ELSE 0 END) AS STATUS_ACTIVE,
  SUM(CASE WHEN CREDIT_ACTIVE = 'Closed' THEN 1 ELSE 0 END) AS STATUS_CLOSED,
  SUM(CASE WHEN CREDIT_ACTIVE = 'Bad debt' THEN 1 ELSE 0 END) AS STATUS_BAD_DEBT,
  COUNT(*) AS TOTAL_CREDITS,
  SAFE_DIVIDE(SUM(CASE WHEN CREDIT_ACTIVE = 'Bad debt' THEN 1 ELSE 0 END), COUNT(*)) AS RATIO_BAD_TO_TOTAL
FROM `{PROJECT_ID}.{BQ_ANALYTICS_DATASET}.bureau_clean`
GROUP BY SK_ID_CURR;
"""

SQL_BUREAU_CREDIT_GROUP_AGG = f"""
CREATE OR REPLACE TABLE `{PROJECT_ID}.{BQ_ANALYTICS_DATASET}.bureau_credit_group_agg` AS
SELECT
  SK_ID_CURR,
  SUM(CASE WHEN CREDIT_GROUP = 'Retail' THEN 1 ELSE 0 END) AS CREDIT_GROUP_RETAIL,
  SUM(CASE WHEN CREDIT_GROUP = 'Asset' THEN 1 ELSE 0 END) AS CREDIT_GROUP_ASSET,
  SUM(CASE WHEN CREDIT_GROUP = 'Business' THEN 1 ELSE 0 END) AS CREDIT_GROUP_BUSINESS,
  SAFE_DIVIDE(SUM(CASE WHEN CREDIT_GROUP = 'Asset' THEN 1 ELSE 0 END), COUNT(*)) AS RATIO_ASSET_TO_TOTAL
FROM `{PROJECT_ID}.{BQ_ANALYTICS_DATASET}.bureau_clean`
GROUP BY SK_ID_CURR;
"""

SQL_BUREAU_NUM_AGG = f"""
CREATE OR REPLACE TABLE `{PROJECT_ID}.{BQ_ANALYTICS_DATASET}.bureau_num_agg` AS
SELECT
  SK_ID_CURR,
  AVG(AMT_CREDIT_SUM) AS AMT_CREDIT_SUM_MEAN,
  AVG(AMT_CREDIT_SUM_DEBT) AS AMT_CREDIT_SUM_DEBT_MEAN,
  AVG(RATIO_DEBT_TO_CREDIT) AS RATIO_DEBT_TO_CREDIT_MEAN,
  AVG(DAYS_CREDIT) AS DAYS_CREDIT_MEAN,
  AVG(DAYS_CREDIT_ENDDATE) AS DAYS_CREDIT_ENDDATE_MEAN
FROM `{PROJECT_ID}.{BQ_ANALYTICS_DATASET}.bureau_clean`
GROUP BY SK_ID_CURR;
"""

SQL_BUREAU_SUMMARY = f"""
CREATE OR REPLACE TABLE `{PROJECT_ID}.{BQ_ANALYTICS_DATASET}.bureau_summary` AS
SELECT
  a.SK_ID_CURR,
  a.STATUS_ACTIVE,
  a.STATUS_CLOSED,
  a.STATUS_BAD_DEBT,
  a.TOTAL_CREDITS,
  a.RATIO_BAD_TO_TOTAL,
  g.CREDIT_GROUP_RETAIL,
  g.CREDIT_GROUP_ASSET,
  g.CREDIT_GROUP_BUSINESS,
  g.RATIO_ASSET_TO_TOTAL,
  n.AMT_CREDIT_SUM_MEAN,
  n.AMT_CREDIT_SUM_DEBT_MEAN,
  n.RATIO_DEBT_TO_CREDIT_MEAN,
  n.DAYS_CREDIT_MEAN,
  n.DAYS_CREDIT_ENDDATE_MEAN
FROM `{PROJECT_ID}.{BQ_ANALYTICS_DATASET}.bureau_active_agg` a
LEFT JOIN `{PROJECT_ID}.{BQ_ANALYTICS_DATASET}.bureau_credit_group_agg` g
  USING (SK_ID_CURR)
LEFT JOIN `{PROJECT_ID}.{BQ_ANALYTICS_DATASET}.bureau_num_agg` n
  USING (SK_ID_CURR);
"""

SQL_POS_AGG = f"""
CREATE OR REPLACE TABLE `{PROJECT_ID}.{BQ_ANALYTICS_DATASET}.pos_agg` AS
WITH x AS (
  SELECT
    SK_ID_PREV,
    CASE
      WHEN NAME_CONTRACT_STATUS IN ('Active', 'Signed', 'Approved') THEN 'Active'
      WHEN NAME_CONTRACT_STATUS IN ('Completed', 'Amortized debt') THEN 'Completed'
      WHEN NAME_CONTRACT_STATUS IN ('Demand', 'Returned to the store', 'Canceled') THEN 'Problematic'
      ELSE 'Unknown'
    END AS STATUS_SIMPLIFIED,
    CNT_INSTALMENT_FUTURE,
    MONTHS_BALANCE
  FROM `{PROJECT_ID}.{BQ_RAW_DATASET}.pos_cash_balance`
)
SELECT
  SK_ID_PREV,
  AVG(CASE WHEN STATUS_SIMPLIFIED='Active' THEN 1 ELSE 0 END) AS POS_RATIO_ACTIVE,
  AVG(CASE WHEN STATUS_SIMPLIFIED='Completed' THEN 1 ELSE 0 END) AS POS_RATIO_COMPLETED,
  AVG(CASE WHEN STATUS_SIMPLIFIED='Problematic' THEN 1 ELSE 0 END) AS POS_RATIO_PROBLEMATIC,
  AVG(CNT_INSTALMENT_FUTURE) AS POS_AVG_INSTALMENT_FUTURE,
  COUNT(*) AS POS_MONTHS_COUNT
FROM x
GROUP BY SK_ID_PREV;
"""

SQL_CC_AGG = f"""
CREATE OR REPLACE TABLE `{PROJECT_ID}.{BQ_ANALYTICS_DATASET}.cc_agg` AS
WITH x AS (
  SELECT
    SK_ID_PREV,
    CASE
      WHEN NAME_CONTRACT_STATUS IN ('Active', 'Signed', 'Approved', 'Sent proposal') THEN 'Active'
      WHEN NAME_CONTRACT_STATUS = 'Completed' THEN 'Completed'
      WHEN NAME_CONTRACT_STATUS IN ('Demand', 'Refused') THEN 'Problematic'
      ELSE 'Unknown'
    END AS STATUS_SIMPLIFIED,
    SAFE_DIVIDE(AMT_BALANCE, NULLIF(AMT_CREDIT_LIMIT_ACTUAL, 0)) AS UTILIZATION,
    SAFE_DIVIDE(AMT_PAYMENT_CURRENT, NULLIF(AMT_DRAWINGS_CURRENT, 0)) AS PAYMENT_RATIO,
    SK_DPD_DEF,
    AMT_PAYMENT_TOTAL_CURRENT,
    AMT_DRAWINGS_CURRENT,
    MONTHS_BALANCE
  FROM `{PROJECT_ID}.{BQ_RAW_DATASET}.credit_card_balance`
)
SELECT
  SK_ID_PREV,
  AVG(CASE WHEN STATUS_SIMPLIFIED='Active' THEN 1 ELSE 0 END) AS CC_RATIO_ACTIVE,
  AVG(CASE WHEN STATUS_SIMPLIFIED='Completed' THEN 1 ELSE 0 END) AS CC_RATIO_COMPLETED,
  AVG(CASE WHEN STATUS_SIMPLIFIED='Problematic' THEN 1 ELSE 0 END) AS CC_RATIO_PROBLEMATIC,
  AVG(IFNULL(UTILIZATION, 0)) AS CC_UTILIZATION_MEAN,
  AVG(IFNULL(PAYMENT_RATIO, 0)) AS CC_PAYMENT_RATIO_MEAN,
  AVG(CASE WHEN SK_DPD_DEF > 0 THEN 1 ELSE 0 END) AS CC_AVG_DPD_DEF,
  AVG(AMT_PAYMENT_TOTAL_CURRENT) AS CC_AVG_PAYMENTS,
  AVG(AMT_DRAWINGS_CURRENT) AS CC_AVG_DRAWINGS,
  COUNT(*) AS CC_MONTHS_COUNT
FROM x
GROUP BY SK_ID_PREV;
"""

SQL_INST_AGG = f"""
CREATE OR REPLACE TABLE `{PROJECT_ID}.{BQ_ANALYTICS_DATASET}.inst_agg` AS
WITH x AS (
  SELECT
    SK_ID_PREV,
    SAFE_DIVIDE(AMT_PAYMENT, NULLIF(AMT_INSTALMENT, 0)) AS PAYMENT_RATIO,
    CASE WHEN (DAYS_ENTRY_PAYMENT - DAYS_INSTALMENT) > 0 THEN 1 ELSE 0 END AS IS_LATE,
    GREATEST(DAYS_ENTRY_PAYMENT - DAYS_INSTALMENT, 0) AS LATE_DAYS,
    AMT_PAYMENT
  FROM `{PROJECT_ID}.{BQ_RAW_DATASET}.installments_payments`
)
SELECT
  SK_ID_PREV,
  AVG(PAYMENT_RATIO) AS INST_PAYMENT_RATIO_MEAN,
  AVG(IS_LATE) AS INST_LATE_PAYMENT_RATIO,
  AVG(LATE_DAYS) AS INST_AVG_DELAY_DAYS,
  AVG(CASE WHEN PAYMENT_RATIO < 1 THEN 1 ELSE 0 END) AS INST_MISSED_PAYMENT_RATE,
  AVG(AMT_PAYMENT) AS INST_AVG_PAYMENT_AMT
FROM x
GROUP BY SK_ID_PREV;
"""

SQL_PREV_APPLICATION_ENRICHED = f"""
CREATE OR REPLACE TABLE `{PROJECT_ID}.{BQ_ANALYTICS_DATASET}.prev_application_enriched` AS
SELECT
  p.*,
  pos.POS_RATIO_ACTIVE,
  pos.POS_RATIO_COMPLETED,
  pos.POS_RATIO_PROBLEMATIC,
  pos.POS_AVG_INSTALMENT_FUTURE,
  pos.POS_MONTHS_COUNT,
  cc.CC_RATIO_ACTIVE,
  cc.CC_RATIO_COMPLETED,
  cc.CC_RATIO_PROBLEMATIC,
  cc.CC_UTILIZATION_MEAN,
  cc.CC_PAYMENT_RATIO_MEAN,
  cc.CC_AVG_DPD_DEF,
  cc.CC_AVG_PAYMENTS,
  cc.CC_AVG_DRAWINGS,
  cc.CC_MONTHS_COUNT,
  inst.INST_PAYMENT_RATIO_MEAN,
  inst.INST_LATE_PAYMENT_RATIO,
  inst.INST_AVG_DELAY_DAYS,
  inst.INST_MISSED_PAYMENT_RATE,
  inst.INST_AVG_PAYMENT_AMT
FROM `{PROJECT_ID}.{BQ_RAW_DATASET}.previous_application` p
LEFT JOIN `{PROJECT_ID}.{BQ_ANALYTICS_DATASET}.pos_agg` pos USING (SK_ID_PREV)
LEFT JOIN `{PROJECT_ID}.{BQ_ANALYTICS_DATASET}.cc_agg` cc USING (SK_ID_PREV)
LEFT JOIN `{PROJECT_ID}.{BQ_ANALYTICS_DATASET}.inst_agg` inst USING (SK_ID_PREV);
"""

SQL_PREV_SUMMARY_AGG = f"""
CREATE OR REPLACE TABLE `{PROJECT_ID}.{BQ_ANALYTICS_DATASET}.prev_summary_agg` AS
WITH med AS (
  SELECT
    APPROX_QUANTILES(AMT_ANNUITY, 2)[OFFSET(1)] AS med_amt_annuity,
    APPROX_QUANTILES(AMT_GOODS_PRICE, 2)[OFFSET(1)] AS med_amt_goods_price,
    APPROX_QUANTILES(CNT_PAYMENT, 2)[OFFSET(1)] AS med_cnt_payment
  FROM `{PROJECT_ID}.{BQ_ANALYTICS_DATASET}.prev_application_enriched`
),
base AS (
  SELECT
    e.SK_ID_CURR,

    -- numerik utama
    e.AMT_APPLICATION,
    e.AMT_CREDIT,
    COALESCE(e.AMT_ANNUITY, med.med_amt_annuity) AS AMT_ANNUITY_IMP,
    COALESCE(e.AMT_GOODS_PRICE, med.med_amt_goods_price) AS AMT_GOODS_PRICE_IMP,
    e.DAYS_DECISION,
    COALESCE(e.CNT_PAYMENT, med.med_cnt_payment) AS CNT_PAYMENT_IMP,

    -- POS (NaN => 0)
    COALESCE(e.POS_RATIO_ACTIVE, 0) AS POS_RATIO_ACTIVE_IMP,
    COALESCE(e.POS_RATIO_COMPLETED, 0) AS POS_RATIO_COMPLETED_IMP,
    COALESCE(e.POS_RATIO_PROBLEMATIC, 0) AS POS_RATIO_PROBLEMATIC_IMP,

    -- CC (NaN => 0)
    COALESCE(e.CC_UTILIZATION_MEAN, 0) AS CC_UTILIZATION_MEAN_IMP,
    COALESCE(e.CC_AVG_DPD_DEF, 0) AS CC_AVG_DPD_DEF_IMP,

    -- INST (NaN => stabil)
    COALESCE(e.INST_PAYMENT_RATIO_MEAN, 1) AS INST_PAYMENT_RATIO_MEAN_IMP,
    COALESCE(e.INST_LATE_PAYMENT_RATIO, 0) AS INST_LATE_PAYMENT_RATIO_IMP,
    COALESCE(e.INST_MISSED_PAYMENT_RATE, 0) AS INST_MISSED_PAYMENT_RATE_IMP,

    -- kategorikal (NaN => 'Unknown')
    COALESCE(e.NAME_CONTRACT_STATUS, 'Unknown') AS NAME_CONTRACT_STATUS_IMP,
    COALESCE(e.NAME_CONTRACT_TYPE, 'Unknown') AS NAME_CONTRACT_TYPE_IMP,
    COALESCE(e.NAME_PORTFOLIO, 'Unknown') AS NAME_PORTFOLIO_IMP,
    COALESCE(e.NAME_CLIENT_TYPE, 'Unknown') AS NAME_CLIENT_TYPE_IMP,
    COALESCE(e.NAME_PRODUCT_TYPE, 'Unknown') AS NAME_PRODUCT_TYPE_IMP,
    COALESCE(e.CODE_REJECT_REASON, 'Unknown') AS CODE_REJECT_REASON_IMP
  FROM `{PROJECT_ID}.{BQ_ANALYTICS_DATASET}.prev_application_enriched` e
  CROSS JOIN med
)
SELECT
  SK_ID_CURR,
  COUNT(*) AS PREV_APP_COUNT,

  -- mean numerik (ekuivalen groupby mean di notebook)
  AVG(AMT_APPLICATION) AS PREV_AMT_APPLICATION_MEAN,
  AVG(AMT_CREDIT) AS PREV_AMT_CREDIT_MEAN,
  AVG(AMT_ANNUITY_IMP) AS PREV_AMT_ANNUITY_MEAN,
  AVG(AMT_GOODS_PRICE_IMP) AS PREV_AMT_GOODS_PRICE_MEAN,
  AVG(DAYS_DECISION) AS PREV_DAYS_DECISION_MEAN,
  AVG(CNT_PAYMENT_IMP) AS PREV_CNT_PAYMENT_MEAN,

  AVG(POS_RATIO_ACTIVE_IMP) AS PREV_POS_RATIO_ACTIVE_MEAN,
  AVG(POS_RATIO_COMPLETED_IMP) AS PREV_POS_RATIO_COMPLETED_MEAN,
  AVG(POS_RATIO_PROBLEMATIC_IMP) AS PREV_POS_RATIO_PROBLEMATIC_MEAN,

  AVG(CC_UTILIZATION_MEAN_IMP) AS PREV_CC_UTILIZATION_MEAN,
  AVG(CC_AVG_DPD_DEF_IMP) AS PREV_CC_AVG_DPD_DEF_MEAN,

  AVG(INST_PAYMENT_RATIO_MEAN_IMP) AS PREV_INST_PAYMENT_RATIO_MEAN,
  AVG(INST_LATE_PAYMENT_RATIO_IMP) AS PREV_INST_LATE_PAYMENT_RATIO_MEAN,
  AVG(INST_MISSED_PAYMENT_RATE_IMP) AS PREV_INST_MISSED_PAYMENT_RATE_MEAN,

  -- dummy-as-proportion untuk kategorikal (menggantikan get_dummies + mean)
  AVG(CASE WHEN NAME_CONTRACT_STATUS_IMP='Approved' THEN 1 ELSE 0 END) AS PREV_CONTRACT_STATUS_APPROVED_RATIO,
  AVG(CASE WHEN NAME_CONTRACT_STATUS_IMP='Refused' THEN 1 ELSE 0 END) AS PREV_CONTRACT_STATUS_REFUSED_RATIO,
  AVG(CASE WHEN NAME_CONTRACT_STATUS_IMP='Canceled' THEN 1 ELSE 0 END) AS PREV_CONTRACT_STATUS_CANCELED_RATIO,
  AVG(CASE WHEN NAME_CONTRACT_STATUS_IMP='Unused offer' THEN 1 ELSE 0 END) AS PREV_CONTRACT_STATUS_UNUSED_OFFER_RATIO,
  AVG(CASE WHEN NAME_CONTRACT_STATUS_IMP='Unknown' THEN 1 ELSE 0 END) AS PREV_CONTRACT_STATUS_UNKNOWN_RATIO,

  AVG(CASE WHEN NAME_CONTRACT_TYPE_IMP='Cash loans' THEN 1 ELSE 0 END) AS PREV_CONTRACT_TYPE_CASH_LOANS_RATIO,
  AVG(CASE WHEN NAME_CONTRACT_TYPE_IMP='Consumer loans' THEN 1 ELSE 0 END) AS PREV_CONTRACT_TYPE_CONSUMER_LOANS_RATIO,
  AVG(CASE WHEN NAME_CONTRACT_TYPE_IMP='Revolving loans' THEN 1 ELSE 0 END) AS PREV_CONTRACT_TYPE_REVOLVING_LOANS_RATIO,
  AVG(CASE WHEN NAME_CONTRACT_TYPE_IMP='Unknown' THEN 1 ELSE 0 END) AS PREV_CONTRACT_TYPE_UNKNOWN_RATIO,

  AVG(CASE WHEN NAME_PORTFOLIO_IMP='Cash' THEN 1 ELSE 0 END) AS PREV_PORTFOLIO_CASH_RATIO,
  AVG(CASE WHEN NAME_PORTFOLIO_IMP='Cards' THEN 1 ELSE 0 END) AS PREV_PORTFOLIO_CARDS_RATIO,
  AVG(CASE WHEN NAME_PORTFOLIO_IMP='POS' THEN 1 ELSE 0 END) AS PREV_PORTFOLIO_POS_RATIO,
  AVG(CASE WHEN NAME_PORTFOLIO_IMP='Cars' THEN 1 ELSE 0 END) AS PREV_PORTFOLIO_CARS_RATIO,
  AVG(CASE WHEN NAME_PORTFOLIO_IMP='Unknown' THEN 1 ELSE 0 END) AS PREV_PORTFOLIO_UNKNOWN_RATIO,

  AVG(CASE WHEN NAME_CLIENT_TYPE_IMP='New' THEN 1 ELSE 0 END) AS PREV_CLIENT_TYPE_NEW_RATIO,
  AVG(CASE WHEN NAME_CLIENT_TYPE_IMP='Repeater' THEN 1 ELSE 0 END) AS PREV_CLIENT_TYPE_REPEATER_RATIO,
  AVG(CASE WHEN NAME_CLIENT_TYPE_IMP='Refreshed' THEN 1 ELSE 0 END) AS PREV_CLIENT_TYPE_REFRESHED_RATIO,
  AVG(CASE WHEN NAME_CLIENT_TYPE_IMP='Unknown' THEN 1 ELSE 0 END) AS PREV_CLIENT_TYPE_UNKNOWN_RATIO,

  AVG(CASE WHEN NAME_PRODUCT_TYPE_IMP='walk-in' THEN 1 ELSE 0 END) AS PREV_PRODUCT_TYPE_WALKIN_RATIO,
  AVG(CASE WHEN NAME_PRODUCT_TYPE_IMP='x-sell' THEN 1 ELSE 0 END) AS PREV_PRODUCT_TYPE_XSELL_RATIO,
  AVG(CASE WHEN NAME_PRODUCT_TYPE_IMP='Unknown' THEN 1 ELSE 0 END) AS PREV_PRODUCT_TYPE_UNKNOWN_RATIO,

  AVG(CASE WHEN CODE_REJECT_REASON_IMP='XAP' THEN 1 ELSE 0 END) AS PREV_REJECT_XAP_RATIO,
  AVG(CASE WHEN CODE_REJECT_REASON_IMP='XNA' THEN 1 ELSE 0 END) AS PREV_REJECT_XNA_RATIO,
  AVG(CASE WHEN CODE_REJECT_REASON_IMP='HC' THEN 1 ELSE 0 END) AS PREV_REJECT_HC_RATIO,
  AVG(CASE WHEN CODE_REJECT_REASON_IMP='LIMIT' THEN 1 ELSE 0 END) AS PREV_REJECT_LIMIT_RATIO,
  AVG(CASE WHEN CODE_REJECT_REASON_IMP='SCO' THEN 1 ELSE 0 END) AS PREV_REJECT_SCO_RATIO,
  AVG(CASE WHEN CODE_REJECT_REASON_IMP='SCOFR' THEN 1 ELSE 0 END) AS PREV_REJECT_SCOFR_RATIO,
  AVG(CASE WHEN CODE_REJECT_REASON_IMP='SYSTEM' THEN 1 ELSE 0 END) AS PREV_REJECT_SYSTEM_RATIO,
  AVG(CASE WHEN CODE_REJECT_REASON_IMP='VERIF' THEN 1 ELSE 0 END) AS PREV_REJECT_VERIF_RATIO,
  AVG(CASE WHEN CODE_REJECT_REASON_IMP='Unknown' THEN 1 ELSE 0 END) AS PREV_REJECT_UNKNOWN_RATIO
FROM base
GROUP BY SK_ID_CURR;
"""

SQL_APPLICATION_TRAIN_FINAL = f"""
-- Final post-merge cleaning adapted from HC-AnalysisData notebook
-- 1) Drop noisy/high-missing property-related columns from application_train (keyword-based)
-- 2) Robust imputations (median/zero/Unknown) + sentinel handling (DAYS_EMPLOYED=365243)
-- 3) Category grouping columns (NAME_TYPE_SUITE_GROUP, NAME_INCOME_TYPE_GROUP, ORGANIZATION_TYPE_GROUP)

DECLARE select_list STRING;

SET select_list = (
  SELECT STRING_AGG(FORMAT('a.%s', column_name), ', ' ORDER BY ordinal_position)
  FROM `{PROJECT_ID}.{BQ_RAW_DATASET}.INFORMATION_SCHEMA.COLUMNS`
  WHERE table_name = 'application_train'
    AND NOT REGEXP_CONTAINS(
      UPPER(column_name),
      r'(AREA|APARTMENTS|FLOOR|YEARS_BUILD|YEARS_BEGIN|LIVING|ENTRANCES|ELEVATORS|HOUSETYPE|WALLSMATERIAL|FONDKAPREMONT|NONLIVING|LANDAREA|BASEMENT|COMMON|TOTALAREA|OWN_CAR_AGE|EMERGENCYSTATE)'
    )
);

EXECUTE IMMEDIATE FORMAT(
'''
CREATE OR REPLACE TABLE `{PROJECT_ID}.{BQ_ANALYTICS_DATASET}.application_train_features` AS
WITH med AS (
  SELECT
    APPROX_QUANTILES(EXT_SOURCE_1, 2)[OFFSET(1)] AS MED_EXT_SOURCE_1,
    APPROX_QUANTILES(AMT_GOODS_PRICE, 2)[OFFSET(1)] AS MED_AMT_GOODS_PRICE,
    APPROX_QUANTILES(AMT_ANNUITY, 2)[OFFSET(1)] AS MED_AMT_ANNUITY,
    APPROX_QUANTILES(EXT_SOURCE_2, 2)[OFFSET(1)] AS MED_EXT_SOURCE_2,
    APPROX_QUANTILES(EXT_SOURCE_3, 2)[OFFSET(1)] AS MED_EXT_SOURCE_3,
    APPROX_QUANTILES(CNT_FAM_MEMBERS, 2)[OFFSET(1)] AS MED_CNT_FAM_MEMBERS,
    APPROX_QUANTILES(DAYS_LAST_PHONE_CHANGE, 2)[OFFSET(1)] AS MED_DAYS_LAST_PHONE_CHANGE,
    APPROX_QUANTILES(OBS_30_CNT_SOCIAL_CIRCLE, 2)[OFFSET(1)] AS MED_OBS_30_CNT_SOCIAL_CIRCLE,
    APPROX_QUANTILES(DEF_30_CNT_SOCIAL_CIRCLE, 2)[OFFSET(1)] AS MED_DEF_30_CNT_SOCIAL_CIRCLE,
    APPROX_QUANTILES(OBS_60_CNT_SOCIAL_CIRCLE, 2)[OFFSET(1)] AS MED_OBS_60_CNT_SOCIAL_CIRCLE,
    APPROX_QUANTILES(DEF_60_CNT_SOCIAL_CIRCLE, 2)[OFFSET(1)] AS MED_DEF_60_CNT_SOCIAL_CIRCLE
  FROM `{PROJECT_ID}.{BQ_RAW_DATASET}.application_train`
),
base AS (
  SELECT
    %s
  FROM `{PROJECT_ID}.{BQ_RAW_DATASET}.application_train` a
),
joined AS (
  SELECT
    base.*
    REPLACE(
      -- Sentinel value handling
      CASE WHEN base.DAYS_EMPLOYED = 365243 THEN NULL ELSE base.DAYS_EMPLOYED END AS DAYS_EMPLOYED,

      -- Categorical imputations
      COALESCE(base.OCCUPATION_TYPE, 'Unknown') AS OCCUPATION_TYPE,
      COALESCE(base.NAME_TYPE_SUITE, 'Unknown') AS NAME_TYPE_SUITE,

      -- Median imputations (robust to outliers)
      COALESCE(base.EXT_SOURCE_1, med.MED_EXT_SOURCE_1) AS EXT_SOURCE_1,
      COALESCE(base.AMT_GOODS_PRICE, med.MED_AMT_GOODS_PRICE) AS AMT_GOODS_PRICE,
      COALESCE(base.AMT_ANNUITY, med.MED_AMT_ANNUITY) AS AMT_ANNUITY,
      COALESCE(base.EXT_SOURCE_2, med.MED_EXT_SOURCE_2) AS EXT_SOURCE_2,
      COALESCE(base.EXT_SOURCE_3, med.MED_EXT_SOURCE_3) AS EXT_SOURCE_3,
      COALESCE(base.CNT_FAM_MEMBERS, med.MED_CNT_FAM_MEMBERS) AS CNT_FAM_MEMBERS,
      COALESCE(base.DAYS_LAST_PHONE_CHANGE, med.MED_DAYS_LAST_PHONE_CHANGE) AS DAYS_LAST_PHONE_CHANGE,
      COALESCE(base.OBS_30_CNT_SOCIAL_CIRCLE, med.MED_OBS_30_CNT_SOCIAL_CIRCLE) AS OBS_30_CNT_SOCIAL_CIRCLE,
      COALESCE(base.DEF_30_CNT_SOCIAL_CIRCLE, med.MED_DEF_30_CNT_SOCIAL_CIRCLE) AS DEF_30_CNT_SOCIAL_CIRCLE,
      COALESCE(base.OBS_60_CNT_SOCIAL_CIRCLE, med.MED_OBS_60_CNT_SOCIAL_CIRCLE) AS OBS_60_CNT_SOCIAL_CIRCLE,
      COALESCE(base.DEF_60_CNT_SOCIAL_CIRCLE, med.MED_DEF_60_CNT_SOCIAL_CIRCLE) AS DEF_60_CNT_SOCIAL_CIRCLE
    ),

    -- Derived employment feature
    SAFE_DIVIDE(
      -(
        CASE WHEN base.DAYS_EMPLOYED = 365243 THEN NULL ELSE base.DAYS_EMPLOYED END
      ),
      365
    ) AS YEARS_EMPLOYED,

    -- Category grouping (noise reduction) - adapted from notebook mappings
    CASE
      WHEN base.NAME_TYPE_SUITE = 'Unaccompanied' THEN 'Unaccompanied'
      WHEN base.NAME_TYPE_SUITE IN ('Family', 'Spouse, partner') THEN 'Family/Spouse'
      WHEN base.NAME_TYPE_SUITE = 'Children' THEN 'With Children'
      WHEN base.NAME_TYPE_SUITE IN ('Other_A', 'Other_B', 'Group of people', 'Unknown') THEN 'Other'
      WHEN base.NAME_TYPE_SUITE IS NULL THEN 'Other'
      ELSE 'Other'
    END AS NAME_TYPE_SUITE_GROUP,

    CASE
      WHEN base.NAME_INCOME_TYPE IN ('Working', 'Commercial associate', 'Businessman', 'Pensioner', 'State servant') THEN base.NAME_INCOME_TYPE
      WHEN base.NAME_INCOME_TYPE IN ('Unemployed', 'Student', 'Maternity leave') THEN 'Other'
      WHEN base.NAME_INCOME_TYPE IS NULL THEN 'Other'
      ELSE 'Other'
    END AS NAME_INCOME_TYPE_GROUP,

    CASE
      -- Private / Business
      WHEN base.ORGANIZATION_TYPE IN (
        'Business Entity Type 1','Business Entity Type 2','Business Entity Type 3',
        'Trade: type 1','Trade: type 2','Trade: type 3','Trade: type 4','Trade: type 5','Trade: type 6','Trade: type 7',
        'Industry: type 1','Industry: type 2','Industry: type 3','Industry: type 4','Industry: type 5','Industry: type 6','Industry: type 7',
        'Industry: type 8','Industry: type 9','Industry: type 10','Industry: type 11','Industry: type 12','Industry: type 13',
        'Construction','Transport: type 1','Transport: type 2','Transport: type 3','Transport: type 4',
        'Restaurant','Hotel','Services','Cleaning','Advertising','Mobile','Telecom','Insurance','Realtor'
      ) THEN 'Private/Business'

      -- Government / Public
      WHEN base.ORGANIZATION_TYPE IN (
        'Government','Police','Military','Security Ministries','Postal','Emergency','Electricity','Religion'
      ) THEN 'Public/Government'

      -- Education
      WHEN base.ORGANIZATION_TYPE IN ('School','University','Kindergarten') THEN 'Education'

      -- Healthcare
      WHEN base.ORGANIZATION_TYPE IN ('Medicine','Hospital') THEN 'Healthcare'

      -- Construction / Infrastructure
      WHEN base.ORGANIZATION_TYPE IN ('Housing','Transport') THEN 'Infrastructure/Construction'

      -- Finance / Legal / Professional
      WHEN base.ORGANIZATION_TYPE IN ('Bank','Legal Services','Security') THEN 'Finance/Professional'

      -- Agriculture
      WHEN base.ORGANIZATION_TYPE = 'Agriculture' THEN 'Agriculture'

      -- Unknown / Other
      WHEN base.ORGANIZATION_TYPE IN ('XNA','Other','Culture') THEN 'Other/Unknown'
      WHEN base.ORGANIZATION_TYPE IS NULL THEN 'Other/Unknown'
      ELSE 'Other/Unknown'
    END AS ORGANIZATION_TYPE_GROUP,

    b.* EXCEPT (SK_ID_CURR),
    p.* EXCEPT (SK_ID_CURR)
  FROM base
  CROSS JOIN med
  LEFT JOIN `{PROJECT_ID}.{BQ_ANALYTICS_DATASET}.bureau_summary` b
    USING (SK_ID_CURR)
  LEFT JOIN `{PROJECT_ID}.{BQ_ANALYTICS_DATASET}.prev_summary_agg` p
    USING (SK_ID_CURR)
)
SELECT
  joined.*
  REPLACE(
    -- Zero-imputation targets: absence-of-event / no prior activity
    COALESCE(joined.AMT_REQ_CREDIT_BUREAU_HOUR, 0) AS AMT_REQ_CREDIT_BUREAU_HOUR,
    COALESCE(joined.AMT_REQ_CREDIT_BUREAU_DAY, 0) AS AMT_REQ_CREDIT_BUREAU_DAY,
    COALESCE(joined.AMT_REQ_CREDIT_BUREAU_WEEK, 0) AS AMT_REQ_CREDIT_BUREAU_WEEK,
    COALESCE(joined.AMT_REQ_CREDIT_BUREAU_MON, 0) AS AMT_REQ_CREDIT_BUREAU_MON,
    COALESCE(joined.AMT_REQ_CREDIT_BUREAU_QRT, 0) AS AMT_REQ_CREDIT_BUREAU_QRT,
    COALESCE(joined.AMT_REQ_CREDIT_BUREAU_YEAR, 0) AS AMT_REQ_CREDIT_BUREAU_YEAR,

    COALESCE(joined.STATUS_ACTIVE, 0) AS STATUS_ACTIVE,
    COALESCE(joined.STATUS_CLOSED, 0) AS STATUS_CLOSED,
    COALESCE(joined.STATUS_BAD_DEBT, 0) AS STATUS_BAD_DEBT,
    COALESCE(joined.TOTAL_CREDITS, 0) AS TOTAL_CREDITS,
    COALESCE(joined.RATIO_BAD_TO_TOTAL, 0) AS RATIO_BAD_TO_TOTAL,

    COALESCE(joined.CREDIT_GROUP_RETAIL, 0) AS CREDIT_GROUP_RETAIL,
    COALESCE(joined.CREDIT_GROUP_ASSET, 0) AS CREDIT_GROUP_ASSET,
    COALESCE(joined.CREDIT_GROUP_BUSINESS, 0) AS CREDIT_GROUP_BUSINESS,
    COALESCE(joined.RATIO_ASSET_TO_TOTAL, 0) AS RATIO_ASSET_TO_TOTAL,
    COALESCE(joined.AMT_CREDIT_SUM_MEAN, 0) AS AMT_CREDIT_SUM_MEAN,
    COALESCE(joined.AMT_CREDIT_SUM_DEBT_MEAN, 0) AS AMT_CREDIT_SUM_DEBT_MEAN,
    COALESCE(joined.RATIO_DEBT_TO_CREDIT_MEAN, 0) AS RATIO_DEBT_TO_CREDIT_MEAN,
    COALESCE(joined.DAYS_CREDIT_MEAN, 0) AS DAYS_CREDIT_MEAN,
    COALESCE(joined.DAYS_CREDIT_ENDDATE_MEAN, 0) AS DAYS_CREDIT_ENDDATE_MEAN,

    -- Previous-application aggregates: if no prior applications, fill with 0
    COALESCE(joined.PREV_APP_COUNT, 0) AS PREV_APP_COUNT,
    COALESCE(joined.PREV_AMT_APPLICATION_MEAN, 0) AS PREV_AMT_APPLICATION_MEAN,
    COALESCE(joined.PREV_AMT_CREDIT_MEAN, 0) AS PREV_AMT_CREDIT_MEAN,
    COALESCE(joined.PREV_AMT_ANNUITY_MEAN, 0) AS PREV_AMT_ANNUITY_MEAN,
    COALESCE(joined.PREV_AMT_GOODS_PRICE_MEAN, 0) AS PREV_AMT_GOODS_PRICE_MEAN,
    COALESCE(joined.PREV_DAYS_DECISION_MEAN, 0) AS PREV_DAYS_DECISION_MEAN,
    COALESCE(joined.PREV_CNT_PAYMENT_MEAN, 0) AS PREV_CNT_PAYMENT_MEAN,
    COALESCE(joined.PREV_POS_RATIO_ACTIVE_MEAN, 0) AS PREV_POS_RATIO_ACTIVE_MEAN,
    COALESCE(joined.PREV_POS_RATIO_COMPLETED_MEAN, 0) AS PREV_POS_RATIO_COMPLETED_MEAN,
    COALESCE(joined.PREV_POS_RATIO_PROBLEMATIC_MEAN, 0) AS PREV_POS_RATIO_PROBLEMATIC_MEAN,
    COALESCE(joined.PREV_CC_UTILIZATION_MEAN, 0) AS PREV_CC_UTILIZATION_MEAN,
    COALESCE(joined.PREV_CC_AVG_DPD_DEF_MEAN, 0) AS PREV_CC_AVG_DPD_DEF_MEAN,
    COALESCE(joined.PREV_INST_PAYMENT_RATIO_MEAN, 0) AS PREV_INST_PAYMENT_RATIO_MEAN,
    COALESCE(joined.PREV_INST_LATE_PAYMENT_RATIO_MEAN, 0) AS PREV_INST_LATE_PAYMENT_RATIO_MEAN,
    COALESCE(joined.PREV_INST_MISSED_PAYMENT_RATE_MEAN, 0) AS PREV_INST_MISSED_PAYMENT_RATE_MEAN,
    COALESCE(joined.PREV_CONTRACT_STATUS_APPROVED_RATIO, 0) AS PREV_CONTRACT_STATUS_APPROVED_RATIO,
    COALESCE(joined.PREV_CONTRACT_STATUS_REFUSED_RATIO, 0) AS PREV_CONTRACT_STATUS_REFUSED_RATIO,
    COALESCE(joined.PREV_CONTRACT_STATUS_CANCELED_RATIO, 0) AS PREV_CONTRACT_STATUS_CANCELED_RATIO,
    COALESCE(joined.PREV_CONTRACT_STATUS_UNUSED_OFFER_RATIO, 0) AS PREV_CONTRACT_STATUS_UNUSED_OFFER_RATIO,
    COALESCE(joined.PREV_CONTRACT_STATUS_UNKNOWN_RATIO, 0) AS PREV_CONTRACT_STATUS_UNKNOWN_RATIO,
    COALESCE(joined.PREV_CONTRACT_TYPE_CASH_LOANS_RATIO, 0) AS PREV_CONTRACT_TYPE_CASH_LOANS_RATIO,
    COALESCE(joined.PREV_CONTRACT_TYPE_CONSUMER_LOANS_RATIO, 0) AS PREV_CONTRACT_TYPE_CONSUMER_LOANS_RATIO,
    COALESCE(joined.PREV_CONTRACT_TYPE_REVOLVING_LOANS_RATIO, 0) AS PREV_CONTRACT_TYPE_REVOLVING_LOANS_RATIO,
    COALESCE(joined.PREV_CONTRACT_TYPE_UNKNOWN_RATIO, 0) AS PREV_CONTRACT_TYPE_UNKNOWN_RATIO,
    COALESCE(joined.PREV_PORTFOLIO_CASH_RATIO, 0) AS PREV_PORTFOLIO_CASH_RATIO,
    COALESCE(joined.PREV_PORTFOLIO_CARDS_RATIO, 0) AS PREV_PORTFOLIO_CARDS_RATIO,
    COALESCE(joined.PREV_PORTFOLIO_POS_RATIO, 0) AS PREV_PORTFOLIO_POS_RATIO,
    COALESCE(joined.PREV_PORTFOLIO_CARS_RATIO, 0) AS PREV_PORTFOLIO_CARS_RATIO,
    COALESCE(joined.PREV_PORTFOLIO_UNKNOWN_RATIO, 0) AS PREV_PORTFOLIO_UNKNOWN_RATIO,
    COALESCE(joined.PREV_CLIENT_TYPE_NEW_RATIO, 0) AS PREV_CLIENT_TYPE_NEW_RATIO,
    COALESCE(joined.PREV_CLIENT_TYPE_REPEATER_RATIO, 0) AS PREV_CLIENT_TYPE_REPEATER_RATIO,
    COALESCE(joined.PREV_CLIENT_TYPE_REFRESHED_RATIO, 0) AS PREV_CLIENT_TYPE_REFRESHED_RATIO,
    COALESCE(joined.PREV_CLIENT_TYPE_UNKNOWN_RATIO, 0) AS PREV_CLIENT_TYPE_UNKNOWN_RATIO,
    COALESCE(joined.PREV_PRODUCT_TYPE_WALKIN_RATIO, 0) AS PREV_PRODUCT_TYPE_WALKIN_RATIO,
    COALESCE(joined.PREV_PRODUCT_TYPE_XSELL_RATIO, 0) AS PREV_PRODUCT_TYPE_XSELL_RATIO,
    COALESCE(joined.PREV_PRODUCT_TYPE_UNKNOWN_RATIO, 0) AS PREV_PRODUCT_TYPE_UNKNOWN_RATIO,
    COALESCE(joined.PREV_REJECT_XAP_RATIO, 0) AS PREV_REJECT_XAP_RATIO,
    COALESCE(joined.PREV_REJECT_XNA_RATIO, 0) AS PREV_REJECT_XNA_RATIO,
    COALESCE(joined.PREV_REJECT_HC_RATIO, 0) AS PREV_REJECT_HC_RATIO,
    COALESCE(joined.PREV_REJECT_LIMIT_RATIO, 0) AS PREV_REJECT_LIMIT_RATIO,
    COALESCE(joined.PREV_REJECT_SCO_RATIO, 0) AS PREV_REJECT_SCO_RATIO,
    COALESCE(joined.PREV_REJECT_SCOFR_RATIO, 0) AS PREV_REJECT_SCOFR_RATIO,
    COALESCE(joined.PREV_REJECT_SYSTEM_RATIO, 0) AS PREV_REJECT_SYSTEM_RATIO,
    COALESCE(joined.PREV_REJECT_VERIF_RATIO, 0) AS PREV_REJECT_VERIF_RATIO,
    COALESCE(joined.PREV_REJECT_UNKNOWN_RATIO, 0) AS PREV_REJECT_UNKNOWN_RATIO
  )
FROM joined;
''',
select_list
);
"""

with DAG(
    dag_id="02_home_credit_transform",
    default_args=default_args,
    schedule_interval="@once",
    catchup=False,
    tags=["home_credit", "transform", "bigquery"],
    concurrency=2,
) as dag:
    bq_create_analytics_dataset = BigQueryInsertJobOperator(
        task_id="bq_create_analytics_dataset",
        location=LOCATION,
        configuration={
            "query": {
                "query": SQL_CREATE_ANALYTICS_DATASET,
                "useLegacySql": False,
            }
        },
    )

    wait_for_application_train = BigQueryTableExistenceSensor(
        task_id="wait_for_application_train",
        project_id=PROJECT_ID,
        dataset_id=BQ_RAW_DATASET,
        table_id="application_train",
        timeout=600,
        poke_interval=360,
        mode="reschedule",
    )

    wait_for_bureau = BigQueryTableExistenceSensor(
        task_id="wait_for_bureau",
        project_id=PROJECT_ID,
        dataset_id=BQ_RAW_DATASET,
        table_id="bureau",
        timeout=600,
        poke_interval=360,
        mode="reschedule",
    )

    wait_for_previous_application = BigQueryTableExistenceSensor(
        task_id="wait_for_previous_application",
        project_id=PROJECT_ID,
        dataset_id=BQ_RAW_DATASET,
        table_id="previous_application",
        timeout=600,
        poke_interval=360,
        mode="reschedule",
    )

    wait_for_pos_cash_balance = BigQueryTableExistenceSensor(
        task_id="wait_for_pos_cash_balance",
        project_id=PROJECT_ID,
        dataset_id=BQ_RAW_DATASET,
        table_id="pos_cash_balance",
        timeout=600,
        poke_interval=360,
        mode="reschedule",
    )

    wait_for_credit_card_balance = BigQueryTableExistenceSensor(
        task_id="wait_for_credit_card_balance",
        project_id=PROJECT_ID,
        dataset_id=BQ_RAW_DATASET,
        table_id="credit_card_balance",
        timeout=600,
        poke_interval=360,
        mode="reschedule",
    )

    wait_for_installments_payments = BigQueryTableExistenceSensor(
        task_id="wait_for_installments_payments",
        project_id=PROJECT_ID,
        dataset_id=BQ_RAW_DATASET,
        table_id="installments_payments",
        timeout=600,
        poke_interval=360,
        mode="reschedule",
    )

    bq_bureau_clean = BigQueryInsertJobOperator(
        task_id="bq_bureau_clean",
        location=LOCATION,
        configuration={
            "query": {
                "query": SQL_BUREAU_CLEAN,
                "useLegacySql": False,
            }
        },
    )

    bq_bureau_active_agg = BigQueryInsertJobOperator(
        task_id="bq_bureau_active_agg",
        location=LOCATION,
        configuration={
            "query": {
                "query": SQL_BUREAU_ACTIVE_AGG,
                "useLegacySql": False,
            }
        },
    )

    bq_bureau_credit_group_agg = BigQueryInsertJobOperator(
        task_id="bq_bureau_credit_group_agg",
        location=LOCATION,
        configuration={
            "query": {
                "query": SQL_BUREAU_CREDIT_GROUP_AGG,
                "useLegacySql": False,
            }
        },
    )

    bq_bureau_num_agg = BigQueryInsertJobOperator(
        task_id="bq_bureau_num_agg",
        location=LOCATION,
        configuration={
            "query": {
                "query": SQL_BUREAU_NUM_AGG,
                "useLegacySql": False,
            }
        },
    )

    bq_bureau_summary = BigQueryInsertJobOperator(
        task_id="bq_bureau_summary",
        location=LOCATION,
        configuration={
            "query": {
                "query": SQL_BUREAU_SUMMARY,
                "useLegacySql": False,
            }
        },
    )

    bq_pos_agg = BigQueryInsertJobOperator(
        task_id="bq_pos_agg",
        location=LOCATION,
        configuration={"query": {"query": SQL_POS_AGG, "useLegacySql": False}},
    )

    bq_cc_agg = BigQueryInsertJobOperator(
        task_id="bq_cc_agg",
        location=LOCATION,
        configuration={"query": {"query": SQL_CC_AGG, "useLegacySql": False}},
    )

    bq_inst_agg = BigQueryInsertJobOperator(
        task_id="bq_inst_agg",
        location=LOCATION,
        configuration={"query": {"query": SQL_INST_AGG, "useLegacySql": False}},
    )

    bq_prev_application_enriched = BigQueryInsertJobOperator(
        task_id="bq_prev_application_enriched",
        location=LOCATION,
        configuration={
            "query": {"query": SQL_PREV_APPLICATION_ENRICHED, "useLegacySql": False}
        },
    )

    bq_prev_summary_agg = BigQueryInsertJobOperator(
        task_id="bq_prev_summary_agg",
        location=LOCATION,
        configuration={"query": {"query": SQL_PREV_SUMMARY_AGG, "useLegacySql": False}},
    )

    bq_application_train_final = BigQueryInsertJobOperator(
        task_id="bq_application_train_final",
        location=LOCATION,
        configuration={
            "query": {"query": SQL_APPLICATION_TRAIN_FINAL, "useLegacySql": False}
        },
    )

    raw_table_sensors = [
        wait_for_application_train,
        wait_for_bureau,
        wait_for_previous_application,
        wait_for_pos_cash_balance,
        wait_for_credit_card_balance,
        wait_for_installments_payments,
    ]

    bq_create_analytics_dataset >> raw_table_sensors
    for sensor in raw_table_sensors:
        sensor >> [bq_bureau_clean, bq_pos_agg, bq_cc_agg, bq_inst_agg]

    bq_bureau_clean >> [
        bq_bureau_active_agg,
        bq_bureau_credit_group_agg,
        bq_bureau_num_agg,
    ]
    [
        bq_bureau_active_agg,
        bq_bureau_credit_group_agg,
        bq_bureau_num_agg,
    ] >> bq_bureau_summary

    (
        [bq_pos_agg, bq_cc_agg, bq_inst_agg]
        >> bq_prev_application_enriched
        >> bq_prev_summary_agg
    )

    [bq_bureau_summary, bq_prev_summary_agg] >> bq_application_train_final
