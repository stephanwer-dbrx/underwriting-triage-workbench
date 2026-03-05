"""Sync gold_submission_profiles from Delta Lake to Lakebase for sub-second UI reads."""

import subprocess
import json
import psycopg2
from psycopg2.extras import execute_values

PROFILE = "underwriting-triage"
PROJECT = "underwriting-ops"
BRANCH = "production"
ENDPOINT = "primary"
DATABASE = "underwriting_ops"
CATALOG = "underwriting_triage_catalog"
SCHEMA = "underwriting"


def get_connection():
    """Get a psycopg2 connection to Lakebase."""
    branch_path = f"projects/{PROJECT}/branches/{BRANCH}"
    endpoint_path = f"{branch_path}/endpoints/{ENDPOINT}"

    host = json.loads(subprocess.run(
        ['databricks', 'postgres', 'list-endpoints', branch_path,
         '--profile', PROFILE, '--output', 'json'],
        capture_output=True, text=True
    ).stdout)[0]['status']['hosts']['host']

    token = json.loads(subprocess.run(
        ['databricks', 'postgres', 'generate-database-credential', endpoint_path,
         '--profile', PROFILE, '--output', 'json'],
        capture_output=True, text=True
    ).stdout)['token']

    email = json.loads(subprocess.run(
        ['databricks', 'current-user', 'me', '--profile', PROFILE, '--output', 'json'],
        capture_output=True, text=True
    ).stdout)['userName']

    return psycopg2.connect(
        host=host, port=5432, database=DATABASE,
        user=email, password=token, sslmode='require'
    )


def fetch_gold_data():
    """Fetch submission profiles from Databricks SQL."""
    result = subprocess.run(
        ['databricks', 'api', 'post', '/api/2.0/sql/statements',
         '--profile', PROFILE, '--json', json.dumps({
             "warehouse_id": "e54031ab192a5d03",
             "statement": f"""
                SELECT submission_id, applicant_name, broker_name, city, state, zip_code,
                       coverage_type, tiv, deductible,
                       ROUND(property_risk_score, 3) as risk_score,
                       risk_tier, ai_recommendation, risk_logic_summary,
                       submission_date,
                       COALESCE(claim_count, 0) as claim_count,
                       COALESCE(ROUND(total_incurred, 2), 0) as total_incurred,
                       COALESCE(severe_claim_count, 0) as severe_claim_count,
                       COALESCE(ROUND(max_single_claim, 2), 0) as max_single_claim,
                       COALESCE(ROUND(geo_risk_score, 3), 0) as geo_risk_score,
                       COALESCE(ROUND(building_age / 80.0, 3), 0) as building_age_score,
                       COALESCE(ROUND(1.0 - LEAST(safety_item_count / 5.0, 1.0), 3), 1.0) as safety_score
                FROM {CATALOG}.{SCHEMA}.gold_submission_profiles
                ORDER BY property_risk_score DESC
             """,
             "wait_timeout": "50s"
         })],
        capture_output=True, text=True
    )

    response = json.loads(result.stdout)
    if response.get('status', {}).get('state') != 'SUCCEEDED':
        raise Exception(f"SQL query failed: {response.get('status', {}).get('error')}")

    return response['result']['data_array']


def sync():
    """Sync gold data to Lakebase tables."""
    print("Fetching gold submission profiles from Databricks...")
    rows = fetch_gold_data()
    print(f"  -> {len(rows)} submissions fetched")

    conn = get_connection()
    cur = conn.cursor()

    print("Syncing to underwriting_triage_queue...")
    # Upsert triage queue
    triage_values = [
        (r[0], r[1], r[2], r[3], r[4], r[5], r[6],
         float(r[7]) if r[7] else 0, float(r[8]) if r[8] else 0,
         float(r[9]) if r[9] else 0, r[10], r[11], r[12], r[13])
        for r in rows
    ]

    execute_values(cur, """
        INSERT INTO underwriting_triage_queue
            (submission_id, applicant_name, broker_name, city, state, zip_code,
             coverage_type, tiv, deductible, risk_score, risk_tier,
             ai_recommendation, risk_logic_summary, submission_date)
        VALUES %s
        ON CONFLICT (submission_id) DO UPDATE SET
            risk_score = EXCLUDED.risk_score,
            risk_tier = EXCLUDED.risk_tier,
            ai_recommendation = EXCLUDED.ai_recommendation,
            risk_logic_summary = EXCLUDED.risk_logic_summary,
            updated_at = NOW()
    """, triage_values)

    print("Syncing to submission_risk_scores...")
    # Upsert risk scores
    score_values = [
        (r[0],  # submission_id
         float(r[9]) if r[9] else 0,   # overall_score
         float(r[9]) if r[9] else 0,   # loss_history_score (approx)
         float(r[18]) if r[18] else 0, # geographic_risk_score
         float(r[19]) if r[19] else 0, # building_age_score
         float(r[20]) if r[20] else 0, # safety_score
         0.0,                           # inspection_score (set separately)
         int(r[14]) if r[14] else 0,   # claim_count
         float(r[15]) if r[15] else 0, # total_incurred
         int(r[16]) if r[16] else 0,   # severe_claim_count
         float(r[17]) if r[17] else 0) # max_single_claim
        for r in rows
    ]

    execute_values(cur, """
        INSERT INTO submission_risk_scores
            (submission_id, overall_score, loss_history_score, geographic_risk_score,
             building_age_score, safety_score, inspection_score,
             claim_count, total_incurred, severe_claim_count, max_single_claim)
        VALUES %s
        ON CONFLICT (submission_id) DO UPDATE SET
            overall_score = EXCLUDED.overall_score,
            loss_history_score = EXCLUDED.loss_history_score,
            geographic_risk_score = EXCLUDED.geographic_risk_score,
            building_age_score = EXCLUDED.building_age_score,
            safety_score = EXCLUDED.safety_score,
            claim_count = EXCLUDED.claim_count,
            total_incurred = EXCLUDED.total_incurred,
            severe_claim_count = EXCLUDED.severe_claim_count,
            max_single_claim = EXCLUDED.max_single_claim,
            scored_at = NOW()
    """, score_values)

    conn.commit()
    print(f"  -> {len(rows)} records synced to both tables")

    # Verify
    cur.execute("SELECT COUNT(*), AVG(risk_score) FROM underwriting_triage_queue")
    count, avg = cur.fetchone()
    print(f"\nVerification: {count} records, avg risk score: {avg:.3f}")

    cur.execute("SELECT risk_tier, COUNT(*) FROM underwriting_triage_queue GROUP BY risk_tier ORDER BY risk_tier")
    for tier, cnt in cur.fetchall():
        print(f"  {tier}: {cnt}")

    cur.close()
    conn.close()
    print("\nSync complete!")


if __name__ == "__main__":
    sync()
