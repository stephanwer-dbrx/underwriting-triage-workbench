# Databricks notebook source
# MAGIC %md
# MAGIC # Deploy Triage Agent as Model Serving Endpoint
# MAGIC Registers the agent with MLflow and deploys to a serving endpoint.

# COMMAND ----------

# MAGIC %pip install databricks-agents mlflow databricks-sdk
# MAGIC %restart_python

# COMMAND ----------

import mlflow
import json
from mlflow.pyfunc import PythonModel
from mlflow.models import infer_signature
from databricks.sdk import WorkspaceClient

mlflow.set_registry_uri("databricks-uc")
CATALOG = "underwriting_triage_catalog"
SCHEMA = "underwriting"

# COMMAND ----------

class UnderwritingTriageAgent(PythonModel):
    """Underwriting triage agent that uses tool calling to analyze submissions."""

    def load_context(self, context):
        from databricks.sdk import WorkspaceClient
        self.w = WorkspaceClient()
        self.llm_endpoint = "databricks-claude-sonnet-4-6"
        self.vs_index = f"{CATALOG}.{SCHEMA}.ideal_risk_profiles_index"

        self.system_prompt = """You are an expert insurance underwriting triage agent for a commercial property insurance carrier.

When reviewing a submission, analyze the data provided and give a structured assessment:

### Submission Summary
Brief overview of the applicant, property, and coverage.

### Risk Assessment
- **Risk Score**: [score] / 1.0
- **Risk Tier**: [High/Medium/Low]
- **Recommendation**: [FAST_TRACK / REFER / DECLINE]

### Risk Logic Summary
Plain-English explanation citing specific claim counts, dollar amounts, geographic scores, building age, and safety equipment.

### Profile Comparison
How the submission compares to the closest ideal risk profile.

### Underwriter Action Items
Specific verification items before final decision.

Rules:
- Always provide explainable, auditable reasoning
- Flag non-renewal notes, flood zones, wildfire proximity
- For DECLINE, explain what would need to change for reconsideration"""

    def _query_submission(self, submission_id: str) -> dict:
        from pyspark.sql import SparkSession
        spark = SparkSession.builder.getOrCreate()

        profile = spark.sql(f"""
            SELECT * FROM {CATALOG}.{SCHEMA}.gold_submission_profiles
            WHERE submission_id = '{submission_id}'
        """).toPandas()

        if profile.empty:
            return {"error": f"Submission {submission_id} not found"}

        losses = spark.sql(f"""
            SELECT claim_date, claim_type, incurred_amount, severity_band
            FROM {CATALOG}.{SCHEMA}.silver_loss_history
            WHERE submission_id = '{submission_id}'
            ORDER BY claim_date DESC
        """).toPandas()

        return {
            "profile": profile.iloc[0].to_dict(),
            "loss_history": losses.to_dict('records')
        }

    def _search_profiles(self, query: str) -> list:
        try:
            results = self.w.vector_search_indexes.query_index(
                index_name=self.vs_index,
                columns=["profile_id", "profile_name", "description",
                         "max_building_age", "max_claims_5yr", "notes"],
                query_text=query,
                num_results=3
            )
            return [dict(zip(
                ["profile_id", "profile_name", "description",
                 "max_building_age", "max_claims_5yr", "notes", "score"],
                row
            )) for row in results.result.data_array]
        except Exception as e:
            return [{"error": str(e)}]

    def predict(self, context, model_input, params=None):
        import pandas as pd

        if isinstance(model_input, pd.DataFrame):
            messages = model_input.to_dict('records')[0].get('messages', [])
        else:
            messages = model_input.get('messages', [])

        user_msg = ""
        for m in messages:
            if m.get('role') == 'user':
                user_msg = m.get('content', '')

        # Extract submission ID if mentioned
        import re
        sub_match = re.search(r'SUB-\d{4}-\d{4}', user_msg)

        context_data = ""
        if sub_match:
            sub_id = sub_match.group()
            data = self._query_submission(sub_id)
            if "error" not in data:
                profile = data["profile"]
                desc = f"{profile.get('occupancy_type', '')} {profile.get('construction_type', '')} in {profile.get('city', '')}, {profile.get('state', '')}"
                similar = self._search_profiles(desc)
                context_data = f"\n\nSUBMISSION DATA:\n{json.dumps(data, default=str)}\n\nMATCHING IDEAL PROFILES:\n{json.dumps(similar, default=str)}"

        full_messages = [
            {"role": "system", "content": self.system_prompt + context_data}
        ] + messages

        response = self.w.serving_endpoints.query(
            name=self.llm_endpoint,
            messages=full_messages,
            max_tokens=4096,
            temperature=0.1
        )

        return response.choices[0].message.content

# COMMAND ----------

# Register the model
with mlflow.start_run(run_name="triage_agent_v1"):
    model_info = mlflow.pyfunc.log_model(
        artifact_path="triage_agent",
        python_model=UnderwritingTriageAgent(),
        registered_model_name=f"{CATALOG}.{SCHEMA}.triage_agent",
        pip_requirements=[
            "databricks-sdk",
            "mlflow",
        ],
        input_example={
            "messages": [
                {"role": "user", "content": "Review submission SUB-2026-0039"}
            ]
        },
    )
    print(f"Model logged: {model_info.model_uri}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Deploy to Serving Endpoint

# COMMAND ----------

from databricks.sdk.service.serving import EndpointCoreConfigInput, ServedEntityInput

w = WorkspaceClient()

# Get latest model version
import time
model_name = f"{CATALOG}.{SCHEMA}.triage_agent"
versions = w.model_versions.list(model_name)
latest_version = max(v.version for v in versions)
print(f"Deploying model version: {latest_version}")

# Create or update serving endpoint
endpoint_name = "underwriting-triage-agent"
try:
    w.serving_endpoints.create_and_wait(
        name=endpoint_name,
        config=EndpointCoreConfigInput(
            served_entities=[
                ServedEntityInput(
                    entity_name=model_name,
                    entity_version=str(latest_version),
                    workload_size="Small",
                    scale_to_zero_enabled=True,
                )
            ]
        ),
    )
    print(f"Endpoint '{endpoint_name}' deployed successfully!")
except Exception as e:
    if "already exists" in str(e):
        w.serving_endpoints.update_config_and_wait(
            name=endpoint_name,
            served_entities=[
                ServedEntityInput(
                    entity_name=model_name,
                    entity_version=str(latest_version),
                    workload_size="Small",
                    scale_to_zero_enabled=True,
                )
            ],
        )
        print(f"Endpoint '{endpoint_name}' updated successfully!")
    else:
        raise e
