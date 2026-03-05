# Databricks notebook source
# MAGIC %md
# MAGIC # Underwriting Triage Agent
# MAGIC AI agent that analyzes insurance submissions and provides risk assessment
# MAGIC with explainable recommendations using RAG over ideal risk profiles.

# COMMAND ----------

# MAGIC %pip install databricks-agents mlflow
# MAGIC %restart_python

# COMMAND ----------

import mlflow
from databricks.sdk import WorkspaceClient

mlflow.set_registry_uri("databricks-uc")
w = WorkspaceClient()

CATALOG = "underwriting_triage_catalog"
SCHEMA = "underwriting"
VS_INDEX = f"{CATALOG}.{SCHEMA}.ideal_risk_profiles_index"
VS_ENDPOINT = "underwriting-vs-endpoint"
LLM_ENDPOINT = "databricks-claude-sonnet-4-6"

# COMMAND ----------

# MAGIC %md
# MAGIC ## Define Agent Tools

# COMMAND ----------

from databricks.sdk.service.catalog import VolumeType
from pyspark.sql import functions as F
import json

def get_submission_details(submission_id: str) -> str:
    """Retrieve full submission details including risk scores and loss history.

    Args:
        submission_id: The submission ID (e.g., 'SUB-2026-0001')

    Returns:
        JSON string with submission profile, loss history, and geographic risk data.
    """
    # Get enriched profile
    profile_df = spark.sql(f"""
        SELECT * FROM {CATALOG}.{SCHEMA}.gold_submission_profiles
        WHERE submission_id = '{submission_id}'
    """)

    if profile_df.count() == 0:
        return json.dumps({"error": f"Submission {submission_id} not found"})

    profile = profile_df.toPandas().iloc[0].to_dict()

    # Get loss history
    losses_df = spark.sql(f"""
        SELECT claim_date, claim_type, incurred_amount, severity_band, description
        FROM {CATALOG}.{SCHEMA}.silver_loss_history
        WHERE submission_id = '{submission_id}'
        ORDER BY claim_date DESC
    """)
    losses = losses_df.toPandas().to_dict('records')

    # Get raw text
    text_df = spark.sql(f"""
        SELECT raw_text FROM {CATALOG}.{SCHEMA}.bronze_submission_texts
        WHERE submission_id = '{submission_id}'
    """)
    raw_text = text_df.collect()[0]['raw_text'] if text_df.count() > 0 else "N/A"

    # Clean up non-serializable fields
    for k, v in profile.items():
        if hasattr(v, 'isoformat'):
            profile[k] = str(v)
        elif v != v:  # NaN check
            profile[k] = None

    return json.dumps({
        "profile": profile,
        "loss_history": losses,
        "raw_submission_text": raw_text
    }, default=str)


def search_ideal_profiles(query: str) -> str:
    """Search the ideal risk profile library using semantic similarity.

    Finds the most similar ideal risk profiles to compare against a submission.

    Args:
        query: Description of the submission characteristics to match against
               (e.g., 'coastal office building with sprinkler system, 2 prior claims')

    Returns:
        JSON string with matching ideal risk profiles and similarity scores.
    """
    try:
        results = w.vector_search_indexes.query_index(
            index_name=VS_INDEX,
            columns=["profile_id", "profile_name", "description", "coverage_type",
                     "construction_type", "max_building_age", "min_safety_items",
                     "max_claims_5yr", "max_loss_ratio", "preferred_inspection_grade",
                     "max_geo_risk_score", "preferred_occupancy_types", "max_tiv",
                     "deductible_range", "notes"],
            query_text=query,
            num_results=3
        )

        matches = []
        for row in results.result.data_array:
            match = dict(zip(
                ["profile_id", "profile_name", "description", "coverage_type",
                 "construction_type", "max_building_age", "min_safety_items",
                 "max_claims_5yr", "max_loss_ratio", "preferred_inspection_grade",
                 "max_geo_risk_score", "preferred_occupancy_types", "max_tiv",
                 "deductible_range", "notes", "score"],
                row
            ))
            matches.append(match)

        return json.dumps({"matching_profiles": matches}, default=str)
    except Exception as e:
        return json.dumps({"error": str(e), "note": "Vector search index may still be syncing"})


def list_pending_submissions(risk_tier: str = None, limit: int = 10) -> str:
    """List pending submissions from the triage queue, optionally filtered by risk tier.

    Args:
        risk_tier: Filter by risk tier - 'High', 'Medium', or 'Low'. If None, returns all.
        limit: Maximum number of results to return (default 10).

    Returns:
        JSON string with list of pending submissions sorted by risk score descending.
    """
    where = f"WHERE risk_tier = '{risk_tier}'" if risk_tier else ""

    df = spark.sql(f"""
        SELECT submission_id, applicant_name, city, state, zip_code,
               coverage_type, tiv, deductible,
               ROUND(property_risk_score, 3) as risk_score,
               risk_tier, ai_recommendation, risk_logic_summary
        FROM {CATALOG}.{SCHEMA}.gold_submission_profiles
        {where}
        ORDER BY property_risk_score DESC
        LIMIT {limit}
    """)

    results = df.toPandas().to_dict('records')
    for r in results:
        for k, v in r.items():
            if hasattr(v, 'isoformat'):
                r[k] = str(v)

    return json.dumps({"submissions": results, "count": len(results)}, default=str)


def get_loss_analytics(state: str = None, coverage_type: str = None) -> str:
    """Get aggregated loss analytics for underwriting KPIs.

    Args:
        state: Filter by US state abbreviation (e.g., 'FL', 'TX'). If None, returns all.
        coverage_type: Filter by coverage type (e.g., 'Property', 'BOP'). If None, returns all.

    Returns:
        JSON with loss ratio, claim frequency, and severity breakdown.
    """
    conditions = []
    if state:
        conditions.append(f"state = '{state}'")
    if coverage_type:
        conditions.append(f"coverage_type = '{coverage_type}'")

    where = "WHERE " + " AND ".join(conditions) if conditions else ""

    df = spark.sql(f"""
        SELECT coverage_type, state, city,
               submission_count, total_claims, total_incurred,
               ROUND(loss_ratio, 6) as loss_ratio,
               ROUND(claim_frequency, 2) as claim_frequency,
               severe_claims
        FROM {CATALOG}.{SCHEMA}.gold_loss_analytics
        {where}
        ORDER BY loss_ratio DESC
        LIMIT 20
    """)

    return json.dumps({"analytics": df.toPandas().to_dict('records')}, default=str)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Define Agent with MLflow

# COMMAND ----------

from mlflow.models import ModelConfig

tools = [
    get_submission_details,
    search_ideal_profiles,
    list_pending_submissions,
    get_loss_analytics
]

SYSTEM_PROMPT = """You are an expert insurance underwriting triage agent for a commercial property insurance carrier. Your role is to help underwriters evaluate submissions efficiently and make data-driven decisions.

## Your Capabilities
You have access to the following tools:
1. **get_submission_details** - Retrieve complete submission data, loss history, and risk scores
2. **search_ideal_profiles** - Compare a submission against the library of ideal risk profiles to find the best match
3. **list_pending_submissions** - View the triage queue filtered by risk tier
4. **get_loss_analytics** - Get aggregated loss KPIs by state or coverage type

## How to Analyze a Submission
When asked to review a submission, always follow this process:
1. Retrieve the full submission details using get_submission_details
2. Search for matching ideal risk profiles using search_ideal_profiles with a description of the submission's key characteristics
3. Compare the submission against the matching profiles
4. Provide your assessment with a clear Risk Logic Summary

## Response Format for Submission Reviews
Always structure your review as:

### Submission Summary
Brief overview of the applicant, property, and coverage requested.

### Risk Assessment
- **Risk Score**: [score] / 1.0
- **Risk Tier**: [High/Medium/Low]
- **Recommendation**: [FAST_TRACK / REFER / DECLINE]

### Risk Logic Summary
Plain-English explanation of the key risk factors driving the recommendation. Be specific — cite claim counts, amounts, geographic scores, building age, and safety equipment.

### Profile Comparison
How the submission compares to the closest ideal risk profile and what gaps exist.

### Underwriter Action Items
Specific items for the underwriter to verify or investigate before final decision.

## Important Rules
- Always provide explainable, auditable reasoning
- Never recommend approval without reviewing loss history
- Flag any non-renewal notes, flood zone concerns, or wildfire proximity
- For DECLINE recommendations, always explain what would need to change for reconsideration
- Use dollar amounts and percentages to support your analysis
"""

# COMMAND ----------

# MAGIC %md
# MAGIC ## Register Agent with MLflow

# COMMAND ----------

import mlflow
from mlflow.models import set_model
from mlflow.models.resources import DatabricksFunction, DatabricksServingEndpoint, DatabricksVectorSearchIndex

# Log the agent
with mlflow.start_run(run_name="underwriting_triage_agent_v1"):
    model_info = mlflow.langchain.log_model(
        lc_model=None,  # We'll use pyfunc instead
        artifact_path="agent",
        registered_model_name=f"{CATALOG}.{SCHEMA}.triage_agent",
    )

# COMMAND ----------

# MAGIC %md
# MAGIC ## Alternative: Direct Chat Agent (No MLflow registration needed)
# MAGIC Use this for immediate testing via the Foundation Model API.

# COMMAND ----------

from databricks.sdk.service.serving import ChatMessage, ChatMessageRole

def run_triage_agent(user_message: str) -> str:
    """Run the triage agent with tool calling via Foundation Model API."""

    # Define tools for the LLM
    tool_definitions = [
        {
            "type": "function",
            "function": {
                "name": "get_submission_details",
                "description": "Retrieve full submission details including risk scores, loss history, and raw text. Use this when asked to review or analyze a specific submission.",
                "parameters": {
                    "type": "object",
                    "properties": {
                        "submission_id": {
                            "type": "string",
                            "description": "The submission ID, e.g. 'SUB-2026-0001'"
                        }
                    },
                    "required": ["submission_id"]
                }
            }
        },
        {
            "type": "function",
            "function": {
                "name": "search_ideal_profiles",
                "description": "Search the ideal risk profile library using semantic similarity to find the best matching profile for a submission.",
                "parameters": {
                    "type": "object",
                    "properties": {
                        "query": {
                            "type": "string",
                            "description": "Description of submission characteristics to match, e.g. 'coastal office building with sprinkler system'"
                        }
                    },
                    "required": ["query"]
                }
            }
        },
        {
            "type": "function",
            "function": {
                "name": "list_pending_submissions",
                "description": "List pending submissions from the triage queue, optionally filtered by risk tier.",
                "parameters": {
                    "type": "object",
                    "properties": {
                        "risk_tier": {
                            "type": "string",
                            "enum": ["High", "Medium", "Low"],
                            "description": "Filter by risk tier"
                        },
                        "limit": {
                            "type": "integer",
                            "description": "Max results (default 10)"
                        }
                    }
                }
            }
        },
        {
            "type": "function",
            "function": {
                "name": "get_loss_analytics",
                "description": "Get aggregated loss analytics and KPIs, optionally filtered by state or coverage type.",
                "parameters": {
                    "type": "object",
                    "properties": {
                        "state": {
                            "type": "string",
                            "description": "US state abbreviation, e.g. 'FL'"
                        },
                        "coverage_type": {
                            "type": "string",
                            "description": "Coverage type, e.g. 'Property'"
                        }
                    }
                }
            }
        }
    ]

    tool_map = {
        "get_submission_details": get_submission_details,
        "search_ideal_profiles": search_ideal_profiles,
        "list_pending_submissions": list_pending_submissions,
        "get_loss_analytics": get_loss_analytics
    }

    messages = [
        {"role": "system", "content": SYSTEM_PROMPT},
        {"role": "user", "content": user_message}
    ]

    # Agentic loop - keep calling until no more tool calls
    for _ in range(5):  # Max 5 iterations
        response = w.serving_endpoints.query(
            name=LLM_ENDPOINT,
            messages=messages,
            tools=tool_definitions,
            max_tokens=4096,
            temperature=0.1
        )

        assistant_msg = response.choices[0].message

        # If no tool calls, return the final response
        if not assistant_msg.tool_calls:
            return assistant_msg.content

        # Process tool calls
        messages.append({
            "role": "assistant",
            "content": assistant_msg.content or "",
            "tool_calls": [
                {
                    "id": tc.id,
                    "type": "function",
                    "function": {
                        "name": tc.function.name,
                        "arguments": tc.function.arguments
                    }
                }
                for tc in assistant_msg.tool_calls
            ]
        })

        for tc in assistant_msg.tool_calls:
            func = tool_map.get(tc.function.name)
            if func:
                args = json.loads(tc.function.arguments)
                result = func(**args)
            else:
                result = json.dumps({"error": f"Unknown tool: {tc.function.name}"})

            messages.append({
                "role": "tool",
                "tool_call_id": tc.id,
                "content": result
            })

    return "Agent reached maximum iterations without completing."

# COMMAND ----------

# MAGIC %md
# MAGIC ## Test the Agent

# COMMAND ----------

# Test 1: Review a high-risk submission
print("=" * 80)
print("TEST 1: Review high-risk submission SUB-2026-0039")
print("=" * 80)
result = run_triage_agent("Please review submission SUB-2026-0039 and provide your triage recommendation.")
print(result)

# COMMAND ----------

# Test 2: List pending high-risk submissions
print("=" * 80)
print("TEST 2: List high-risk submissions")
print("=" * 80)
result = run_triage_agent("Show me all high-risk submissions that need immediate attention.")
print(result)

# COMMAND ----------

# Test 3: Analyze a low-risk submission
print("=" * 80)
print("TEST 3: Review a low-risk submission")
print("=" * 80)
result = run_triage_agent("Review submission SUB-2026-0001 and compare it against ideal risk profiles.")
print(result)
