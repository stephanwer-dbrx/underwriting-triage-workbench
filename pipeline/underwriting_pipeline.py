# Databricks notebook source
# MAGIC %md
# MAGIC # Underwriting Triage Pipeline
# MAGIC Lakeflow Spark Declarative Pipeline that ingests broker submissions, extracts features,
# MAGIC joins with external risk feeds, and produces enriched Silver tables for triage.

# COMMAND ----------

import dlt
from pyspark.sql import functions as F
from pyspark.sql.types import *

CATALOG = "underwriting_triage_catalog"
SCHEMA = "underwriting"
VOLUME_PATH = f"/Volumes/{CATALOG}/{SCHEMA}"

# COMMAND ----------

# MAGIC %md
# MAGIC ## Bronze Layer: Raw Ingestion

# COMMAND ----------

@dlt.table(
    name="bronze_submissions",
    comment="Raw broker submissions ingested from CSV",
    table_properties={"quality": "bronze"}
)
def bronze_submissions():
    return (
        spark.read.format("csv")
        .option("header", True)
        .option("inferSchema", True)
        .load(f"{VOLUME_PATH}/raw_submissions/submissions.csv")
    )


@dlt.table(
    name="bronze_loss_history",
    comment="Raw loss/claims history ingested from CSV",
    table_properties={"quality": "bronze"}
)
def bronze_loss_history():
    return (
        spark.read.format("csv")
        .option("header", True)
        .option("inferSchema", True)
        .load(f"{VOLUME_PATH}/raw_submissions/loss_history.csv")
    )


@dlt.table(
    name="bronze_external_risk",
    comment="External risk feeds by zip code (weather, crime, flood zones)",
    table_properties={"quality": "bronze"}
)
def bronze_external_risk():
    return (
        spark.read.format("csv")
        .option("header", True)
        .option("inferSchema", True)
        .load(f"{VOLUME_PATH}/risk_feeds/external_risk_feeds.csv")
    )


@dlt.table(
    name="bronze_submission_texts",
    comment="Raw unstructured submission text blocks from Volume",
    table_properties={"quality": "bronze"}
)
def bronze_submission_texts():
    return (
        spark.read.format("text")
        .option("wholetext", True)
        .load(f"{VOLUME_PATH}/raw_submissions/submission_texts/")
        .withColumn("file_path", F.col("_metadata.file_path"))
        .withColumn(
            "submission_id",
            F.regexp_extract(F.col("file_path"), r"(SUB-\d{4}-\d{4})", 1)
        )
        .withColumnRenamed("value", "raw_text")
        .drop("file_path")
    )

# COMMAND ----------

# MAGIC %md
# MAGIC ## Silver Layer: Cleaned & Enriched

# COMMAND ----------

@dlt.table(
    name="silver_submissions",
    comment="Cleaned submissions with typed columns and PII masking",
    table_properties={"quality": "silver"}
)
@dlt.expect_or_drop("valid_submission_id", "submission_id IS NOT NULL")
@dlt.expect_or_drop("valid_tiv", "tiv > 0")
@dlt.expect("valid_zip", "zip_code IS NOT NULL AND length(zip_code) = 5")
def silver_submissions():
    return (
        dlt.read("bronze_submissions")
        .withColumn("tiv", F.col("tiv").cast("double"))
        .withColumn("coverage_limit", F.col("coverage_limit").cast("double"))
        .withColumn("deductible", F.col("deductible").cast("double"))
        .withColumn("square_footage", F.col("square_footage").cast("int"))
        .withColumn("stories", F.col("stories").cast("int"))
        .withColumn("year_built", F.col("year_built").cast("int"))
        .withColumn("num_prior_claims", F.col("num_prior_claims").cast("int"))
        .withColumn("total_incurred_losses", F.col("total_incurred_losses").cast("double"))
        .withColumn("submission_date", F.to_date("submission_date"))
        .withColumn("effective_date", F.to_date("effective_date"))
        .withColumn("expiration_date", F.to_date("expiration_date"))
        .withColumn("building_age", F.lit(2026) - F.col("year_built"))
        .withColumn("coverage_ratio", F.round(F.col("coverage_limit") / F.col("tiv"), 4))
        .withColumn("loss_per_sqft",
            F.when(F.col("square_footage") > 0,
                   F.round(F.col("total_incurred_losses") / F.col("square_footage"), 2))
            .otherwise(0.0))
        # PII masking: mask FEIN
        .withColumn("fein_masked",
            F.concat(F.lit("**-***"), F.substring(F.col("fein"), 8, 4)))
        .drop("fein")
        .withColumnRenamed("fein_masked", "fein")
        # PII masking: mask phone
        .withColumn("applicant_phone_masked",
            F.concat(F.lit("(***) ***-"), F.substring(F.col("applicant_phone"), -4, 4)))
        .drop("applicant_phone")
        .withColumnRenamed("applicant_phone_masked", "applicant_phone")
    )


@dlt.table(
    name="silver_loss_history",
    comment="Cleaned loss history with typed dates and amounts",
    table_properties={"quality": "silver"}
)
@dlt.expect_or_drop("valid_amount", "incurred_amount > 0")
def silver_loss_history():
    return (
        dlt.read("bronze_loss_history")
        .withColumn("claim_date", F.to_date("claim_date"))
        .withColumn("incurred_amount", F.col("incurred_amount").cast("double"))
        .withColumn("claim_year", F.year("claim_date"))
        .withColumn("severity_band",
            F.when(F.col("incurred_amount") >= 100000, "Severe")
            .when(F.col("incurred_amount") >= 25000, "Moderate")
            .otherwise("Minor"))
    )


@dlt.table(
    name="silver_external_risk",
    comment="External risk scores with composite risk rating",
    table_properties={"quality": "silver"}
)
def silver_external_risk():
    return (
        dlt.read("bronze_external_risk")
        .withColumn("weather_risk_score", F.col("weather_risk_score").cast("double"))
        .withColumn("wildfire_risk", F.col("wildfire_risk").cast("double"))
        .withColumn("crime_score", F.col("crime_score").cast("double"))
        .withColumn("earthquake_risk", F.col("earthquake_risk").cast("double"))
        .withColumn("avg_wind_speed_mph", F.col("avg_wind_speed_mph").cast("double"))
        # Composite geographic risk score (weighted average)
        .withColumn("geo_risk_score",
            F.round(
                F.col("weather_risk_score") * 0.35 +
                F.col("wildfire_risk") * 0.20 +
                F.col("crime_score") * 0.15 +
                F.col("earthquake_risk") * 0.15 +
                F.least(F.col("avg_wind_speed_mph") / 50.0, F.lit(1.0)) * 0.15,
                3
            ))
        .withColumn("risk_tier",
            F.when(F.col("geo_risk_score") >= 0.6, "High")
            .when(F.col("geo_risk_score") >= 0.35, "Medium")
            .otherwise("Low"))
    )

# COMMAND ----------

# MAGIC %md
# MAGIC ## Silver Layer: Feature Extraction from Unstructured Text

# COMMAND ----------

@dlt.table(
    name="silver_extracted_features",
    comment="Features extracted from unstructured submission text blocks via regex",
    table_properties={"quality": "silver"}
)
def silver_extracted_features():
    df = dlt.read("bronze_submission_texts")

    return (
        df
        # Extract construction type
        .withColumn("ext_construction_type",
            F.regexp_extract("raw_text", r"Construction Type:\s*(.+?)(?:\n|$)", 1))
        # Extract year built
        .withColumn("ext_year_built",
            F.regexp_extract("raw_text", r"Year Built:\s*(\d{4})", 1).cast("int"))
        # Extract TIV
        .withColumn("ext_tiv",
            F.regexp_replace(
                F.regexp_extract("raw_text", r"Total Insured Value \(TIV\):\s*\$([\d,]+)", 1),
                ",", "").cast("double"))
        # Extract deductible
        .withColumn("ext_deductible",
            F.regexp_replace(
                F.regexp_extract("raw_text", r"Deductible:\s*\$([\d,]+)", 1),
                ",", "").cast("double"))
        # Extract occupancy type
        .withColumn("ext_occupancy_type",
            F.regexp_extract("raw_text", r"Occupancy Type:\s*(.+?)(?:\n|$)", 1))
        # Extract safety equipment
        .withColumn("ext_safety_equipment",
            F.regexp_extract("raw_text", r"Equipment:\s*(.+?)(?:\n|$)", 1))
        # Count safety items
        .withColumn("safety_item_count",
            F.when(F.col("ext_safety_equipment") == "None reported", 0)
            .otherwise(F.size(F.split(F.col("ext_safety_equipment"), ","))))
        # Extract inspection grade
        .withColumn("ext_inspection_grade",
            F.regexp_extract("raw_text", r"Inspection Grade:\s*([A-D])", 1))
        # Extract total incurred losses from text
        .withColumn("ext_total_incurred",
            F.regexp_replace(
                F.regexp_extract("raw_text", r"Total Incurred Losses:\s*\$([\d,]+)", 1),
                ",", "").cast("double"))
        # Count claims mentioned in text
        .withColumn("ext_claim_count",
            F.regexp_extract("raw_text", r"across\s+(\d+)\s+claim", 1).cast("int"))
        # Check for high-risk notes
        .withColumn("has_flood_zone_note",
            F.col("raw_text").contains("flood zone").cast("boolean"))
        .withColumn("has_nonrenewal_note",
            F.col("raw_text").contains("non-renewed").cast("boolean"))
        .withColumn("has_wildfire_note",
            F.col("raw_text").contains("wildfire").cast("boolean"))
        .withColumn("has_fire_exposure_note",
            F.col("raw_text").contains("fire exposure").cast("boolean"))
        .drop("raw_text", "file_name")
    )

# COMMAND ----------

# MAGIC %md
# MAGIC ## Gold Layer: Enriched Submission Profile

# COMMAND ----------

@dlt.table(
    name="gold_submission_profiles",
    comment="Enriched submission profiles joining submissions, loss stats, risk scores, and extracted features",
    table_properties={"quality": "gold"}
)
def gold_submission_profiles():
    submissions = dlt.read("silver_submissions")
    risk = dlt.read("silver_external_risk")
    features = dlt.read("silver_extracted_features")

    # Aggregate loss history per submission
    loss_agg = (
        dlt.read("silver_loss_history")
        .groupBy("submission_id")
        .agg(
            F.count("*").alias("claim_count"),
            F.sum("incurred_amount").alias("total_incurred"),
            F.max("incurred_amount").alias("max_single_claim"),
            F.avg("incurred_amount").alias("avg_claim_amount"),
            F.countDistinct("claim_type").alias("distinct_claim_types"),
            F.sum(F.when(F.col("severity_band") == "Severe", 1).otherwise(0)).alias("severe_claim_count"),
            F.max("claim_date").alias("most_recent_claim"),
            F.collect_set("claim_type").alias("claim_types_list")
        )
    )

    # Join everything together
    enriched = (
        submissions
        .join(risk, submissions.zip_code == risk.zip_code, "left")
        .drop(risk.zip_code)
        .join(loss_agg, "submission_id", "left")
        .join(features, "submission_id", "left")
        # Fill nulls for submissions with no claims
        .fillna(0, subset=["claim_count", "total_incurred", "max_single_claim",
                           "avg_claim_amount", "distinct_claim_types", "severe_claim_count"])
        # Composite risk score
        .withColumn("property_risk_score",
            F.round(
                # Building age factor (older = riskier)
                F.least(F.col("building_age") / 80.0, F.lit(1.0)) * 0.15 +
                # Loss history factor
                F.least(F.col("claim_count") / 8.0, F.lit(1.0)) * 0.25 +
                # Loss severity factor
                F.least(F.coalesce(F.col("total_incurred"), F.lit(0)) / 1000000.0, F.lit(1.0)) * 0.20 +
                # Geographic risk
                F.coalesce(F.col("geo_risk_score"), F.lit(0.3)) * 0.20 +
                # Safety equipment (fewer = riskier)
                (1.0 - F.least(F.coalesce(F.col("safety_item_count"), F.lit(0)) / 5.0, F.lit(1.0))) * 0.10 +
                # Inspection grade factor
                F.when(F.col("ext_inspection_grade") == "D", 1.0)
                .when(F.col("ext_inspection_grade") == "C", 0.7)
                .when(F.col("ext_inspection_grade") == "B", 0.3)
                .otherwise(0.1) * 0.10,
                3
            ))
        # AI triage recommendation
        .withColumn("ai_recommendation",
            F.when(F.col("property_risk_score") >= 0.55, "DECLINE")
            .when(F.col("property_risk_score") >= 0.35, "REFER")
            .otherwise("FAST_TRACK"))
        .withColumn("risk_tier",
            F.when(F.col("property_risk_score") >= 0.55, "High")
            .when(F.col("property_risk_score") >= 0.35, "Medium")
            .otherwise("Low"))
        # Risk logic summary
        .withColumn("risk_logic_summary",
            F.concat_ws("; ",
                F.when(F.col("claim_count") >= 4,
                    F.concat(F.lit("High claim frequency: "), F.col("claim_count"), F.lit(" claims in 5 years")))
                .otherwise(F.lit(None)),
                F.when(F.col("severe_claim_count") > 0,
                    F.concat(F.lit("Severe claims: "), F.col("severe_claim_count"), F.lit(" claim(s) over $100K")))
                .otherwise(F.lit(None)),
                F.when(F.col("geo_risk_score") >= 0.6,
                    F.concat(F.lit("High geographic risk (score: "), F.round(F.col("geo_risk_score"), 2), F.lit(")")))
                .otherwise(F.lit(None)),
                F.when(F.col("building_age") >= 40,
                    F.concat(F.lit("Aging structure: built "), F.col("year_built"), F.lit(" ("), F.col("building_age"), F.lit(" years old)")))
                .otherwise(F.lit(None)),
                F.when(F.col("ext_inspection_grade").isin("C", "D"),
                    F.concat(F.lit("Below-average inspection grade: "), F.col("ext_inspection_grade")))
                .otherwise(F.lit(None)),
                F.when(F.col("safety_item_count") == 0,
                    F.lit("No safety equipment reported"))
                .otherwise(F.lit(None)),
                F.when(F.col("has_nonrenewal_note") == True,
                    F.lit("Previous carrier non-renewed policy"))
                .otherwise(F.lit(None)),
                F.when(F.col("has_flood_zone_note") == True,
                    F.lit("Property in designated flood zone"))
                .otherwise(F.lit(None)),
                F.when(F.col("has_wildfire_note") == True,
                    F.lit("Near active wildfire zone"))
                .otherwise(F.lit(None))
            ))
        .withColumn("processed_at", F.current_timestamp())
    )

    return enriched

# COMMAND ----------

# MAGIC %md
# MAGIC ## Gold Layer: Loss Analytics

# COMMAND ----------

@dlt.table(
    name="gold_loss_analytics",
    comment="Aggregated loss analytics for underwriting KPIs",
    table_properties={"quality": "gold"}
)
def gold_loss_analytics():
    submissions = dlt.read("silver_submissions")
    losses = dlt.read("silver_loss_history")

    return (
        submissions
        .join(losses, "submission_id", "left")
        .groupBy("coverage_type", "state", "city")
        .agg(
            F.countDistinct("submission_id").alias("submission_count"),
            F.sum("tiv").alias("total_tiv"),
            F.count("claim_date").alias("total_claims"),
            F.sum("incurred_amount").alias("total_incurred"),
            F.avg("incurred_amount").alias("avg_claim_amount"),
            F.sum(F.when(F.col("severity_band") == "Severe", 1).otherwise(0)).alias("severe_claims"),
        )
        .withColumn("loss_ratio",
            F.when(F.col("total_tiv") > 0,
                   F.round(F.col("total_incurred") / F.col("total_tiv"), 6))
            .otherwise(0.0))
        .withColumn("claim_frequency",
            F.when(F.col("submission_count") > 0,
                   F.round(F.col("total_claims") / F.col("submission_count"), 2))
            .otherwise(0.0))
    )
