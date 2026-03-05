# Intelligent Underwriting Triage Agent

## Overview

An AI-powered underwriting triage system for insurance carriers that replaces manual submission review with intelligent, explainable risk assessment. Commercial underwriters currently spend ~60% of their time on low-value data entry — this agent automates intake, extracts risk features from unstructured documents, scores submissions, and presents a one-click triage workbench.

## Architecture

```
Broker Submissions (PDF/JSON)          External Risk Feeds (weather/crime)
         |                                        |
         v                                        v
   [ Unity Catalog Volume: raw_submissions ]  [ UC Volume: risk_feeds ]
         |                                        |
         +------------------+---------------------+
                            |
                            v
              [ Lakeflow Declarative Pipeline ]
              - Extract loss history from text
              - Parse property features
              - Join external risk scores
                            |
                     +------+------+
                     v             v
              [ Silver Tables ]   [ Vector Index ]
              (structured)        (ideal risk profiles)
                     |             |
                     v             v
              [ Agent Bricks Model Serving ]
              - RAG intake agent (feature extraction)
              - Risk scoring with explainability
              - Compares against ideal risk profiles
                     |
                     v
              [ Lakebase (Serverless Postgres) ]
              - underwriting_triage_queue
              - submission_risk_scores
              - underwriter_notes
                     |
          +----------+----------+
          v                     v
   [ Databricks App ]    [ Genie Space ]
   "Triage Workbench"    Conversational
   Fast-Track/Refer/     underwriting
   Decline actions       queries + KPIs
```

## Functional Requirements

### Phase 1: Data Foundation
- [x] Generate mock broker submission dataset (60 property submissions as text blocks with address, coverage requested, prior losses over 5 years)
- [x] Generate mock historical loss data (185 claims records, incurred amounts, loss types)
- [x] Generate mock external risk feeds (40 zip-code risk scores: weather, crime, flood, wildfire, earthquake)
- [x] Upload all mock data to Unity Catalog Volumes under `underwriting_triage_catalog`
- [x] Apply ABAC policies so junior underwriters only see relevant policy tiers

### Phase 2: Ingestion Pipeline
- [x] Build Lakeflow Spark Declarative Pipeline (10 tables: bronze/silver/gold medallion)
- [x] Automate extraction of loss history and property features from unstructured text into Silver tables
- [x] Join submissions with external risk feeds (weather/crime scores) on location
- [x] Calculate derived fields: total incurred losses, claim frequency, composite geographic risk score
- [x] Apply PII masking on sensitive applicant data (FEIN, phone) via Unity Catalog

### Phase 3: AI Agents
- [x] Build "Intake Agent" that extracts key risk features from unstructured submission text:
  - Prior claims count and severity
  - Safety/loss prevention equipment present
  - Property characteristics (age, construction type, occupancy)
  - Coverage gaps or unusual requests
- [x] Deploy RAG-based agent via Foundation Model API with Vector Search to compare new submissions against 8 "Ideal Risk Profiles"
- [x] Each agent response includes a "Risk Logic Summary" — plain-English explanation of the triage decision
- [x] Risk scoring completes within 30 seconds of submission ingestion

### Phase 4: Operational Store
- [x] Design Lakebase schema for `underwriting_triage_queue` (submission_id, risk_tier, ai_recommendation, risk_logic_summary, underwriter_assigned, status, timestamps)
- [x] Design Lakebase schema for `submission_risk_scores` (submission_id, risk_score, component_scores, model_version)
- [x] Design Lakebase schema for `underwriter_notes` (note_id, submission_id, underwriter_id, note_text, action_taken)
- [x] Upsert service writes 60 risk scores and submission status to Lakebase for sub-second UI reads

### Phase 5: Triage Workbench (Databricks App)
- [x] Build "Triage Workbench" app with queue view showing pending submissions ranked by risk score
- [x] Submission detail view: AI risk summary, extracted features, risk score breakdown bars, external risk factors
- [x] One-click action buttons: **Fast-Track** (auto-approve low-risk), **Refer** (escalate to senior UW), **Decline** (reject with reason)
- [x] Underwriter notes panel for adding context to decisions
- [x] Audit trail: every action is logged with timestamp, user, and AI recommendation at time of decision

### Phase 6: Conversational Underwriting (Genie Space)
- [x] Configure Genie Space over Silver/Gold tables with Certified SQL
- [x] Support queries like: "Show me all pending property submissions in hurricane-prone zones with a deductible under $50k"
- [x] Curate KPIs: **Loss Ratio**, **Quote-to-Bind Rate**, submission volume by risk tier, average processing time
- [x] Write Genie instructions defining domain terms (e.g., "High Exposure = TIV exceeds $10M in a coastal zip code")

## Technical Stack

| Component | Databricks Service | Purpose |
|-----------|-------------------|---------|
| Data catalog | Unity Catalog (`Underwriting_Intelligence`) | Governance, ABAC, PII masking, lineage |
| Raw storage | UC Volumes | Mock submissions, loss data, risk feeds |
| Ingestion | Lakeflow Spark Declarative Pipelines | Ingest, transform, extract features into Silver |
| AI/ML | Agent Bricks Model Serving + Vector Search | Intake agent, risk scoring, RAG over risk profiles |
| Operational DB | Lakebase (Serverless Postgres) | Triage queue, scores, notes — sub-second reads |
| App | Databricks Apps | Triage Workbench UI (FastAPI + React) |
| Analytics | Databricks Genie | Conversational queries, certified KPIs |
| Dev workflow | Databricks Connect | Local development against workspace compute |

## Data Model

### Silver Tables (Delta Lake)
- `submissions` — parsed broker submissions (submission_id, broker_id, applicant_name, address, zip_code, coverage_type, coverage_amount, deductible, requested_effective_date, raw_text)
- `loss_history` — extracted claims (submission_id, claim_date, claim_type, incurred_amount, description)
- `property_features` — extracted property attributes (submission_id, construction_type, year_built, square_footage, safety_equipment, occupancy_type)
- `external_risk_scores` — by zip code (zip_code, weather_risk_score, crime_score, flood_zone, wildfire_risk)

### Lakebase Tables (Postgres)
- `underwriting_triage_queue` — active triage state (submission_id PK, risk_tier, risk_score, ai_recommendation, risk_logic_summary, status, underwriter_id, created_at, updated_at)
- `submission_risk_scores` — detailed scoring (submission_id PK, overall_score, loss_history_score, location_score, property_score, model_version, scored_at)
- `underwriter_notes` — action log (note_id PK, submission_id FK, underwriter_id, note_text, action enum[FAST_TRACK, REFER, DECLINE], created_at)

### Vector Index
- `ideal_risk_profiles` — embeddings of historically profitable policies for RAG similarity matching

## Deployed Resources

### Pipeline
- **DLT Pipeline ID**: `0cbd0ffe-210d-47ad-8376-f9be8110911d` (Underwriting Triage Pipeline)

### AI / Vector Search
- **VS Endpoint**: `underwriting-vs-endpoint`
- **VS Index**: `underwriting_triage_catalog.underwriting.ideal_risk_profiles_index`
- **LLM Endpoint**: `databricks-claude-sonnet-4-6` (Foundation Model API)
- **Embedding Model**: `databricks-gte-large-en`
- **Ideal Risk Profiles**: 8 profiles in `ideal_risk_profiles` table

### Notebooks
- `/Workspace/Users/stephan.wernz@databricks.com/underwriting-triage/underwriting_pipeline`
- `/Workspace/Users/stephan.wernz@databricks.com/underwriting-triage/triage_agent`
- `/Workspace/Users/stephan.wernz@databricks.com/underwriting-triage/agent_serving`

### Lakebase (Serverless Postgres)
- **Project**: `underwriting-ops`
- **Branch**: `production`
- **Endpoint**: `primary`
- **Host**: `ep-floral-shadow-d2e5u4ku.database.us-east-1.cloud.databricks.com`
- **Database**: `underwriting_ops`
- **Tables**: `underwriting_triage_queue`, `submission_risk_scores`, `underwriter_notes`
- **Sync script**: `sync_to_lakebase.py`

### Databricks App
- **Name**: `triage-workbench`
- **URL**: https://triage-workbench-7474653047032584.aws.databricksapps.com
- **Backend**: FastAPI (main.py) connecting to Lakebase
- **Frontend**: Single-page HTML/JS app (static/index.html)
- **Source**: `/Workspace/Users/stephan.wernz@databricks.com/underwriting-triage/app`

### Genie Space
- **Name**: Underwriting Risk and Loss Analytics
- **Space ID**: `01f1188be3411b77b4c51cadc9101bd6`
- **URL**: https://fevm-underwriting-triage.cloud.databricks.com/genie/rooms/01f1188be3411b77b4c51cadc9101bd6
- **Tables**: gold_submission_profiles, gold_loss_analytics, silver_submissions, silver_loss_history, silver_external_risk
- **Certified SQL**: Loss Ratio by Coverage Type, High Risk Coastal Exposure
- **Instructions**: Domain terminology (TIV, Risk Tier, Loss Ratio, etc.), data relationships, query conventions

### SQL Warehouse
- **ID**: `e54031ab192a5d03` (Serverless Starter Warehouse)

## Key Constraints
- **30-second SLA**: Submission ingestion to scored triage recommendation
- **Explainability**: Every AI decision includes Risk Logic Summary (regulatory requirement)
- **PII masking**: Unity Catalog enforces column-level masking; AI agents never see raw PII
- **Auditability**: Full lineage from raw submission to triage decision via Unity Catalog
- **ABAC**: Junior underwriters see only their assigned policy tiers

## Workspace

| Property | Value |
|----------|-------|
| URL | https://fevm-underwriting-triage.cloud.databricks.com |
| Workspace ID | 7474653047032584 |
| CLI Profile | `underwriting-triage` |
| Catalog | `underwriting_triage_catalog` |
| Region | us-east-1 |
| Template | AWS Stable Serverless |
| Expires | 2026-04-04 |

## Development Approach
- Use Databricks Connect for local development of extraction/scoring logic
- Use Claude/AI tools for mock data generation (50+ realistic property submissions)
- FastAPI backend + React frontend for the Triage Workbench Databricks App
- All AI prompts and agent configurations stored in version control
- CLI profile: `databricks --profile underwriting-triage`
