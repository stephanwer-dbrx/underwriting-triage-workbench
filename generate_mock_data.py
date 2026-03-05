"""Generate mock insurance underwriting datasets for the Triage Agent."""

import json
import random
import csv
import os
from datetime import datetime, timedelta

random.seed(42)

OUTPUT_DIR = "/Users/stephan.wernz/tko/mock_data"
os.makedirs(OUTPUT_DIR, exist_ok=True)

# --- Reference data ---

STREETS = [
    "Oak Ave", "Main St", "Elm Dr", "Pine Rd", "Maple Ln", "Cedar Blvd",
    "Birch Way", "Walnut St", "Spruce Ct", "Ash Pl", "Harbor Blvd",
    "Ocean Dr", "Palm Ave", "Sunset Blvd", "River Rd", "Lake St",
    "Mountain View Dr", "Valley Rd", "Industrial Pkwy", "Commerce Blvd"
]

CITIES_STATES_ZIPS = [
    ("Miami", "FL", "33101"), ("Fort Lauderdale", "FL", "33301"),
    ("Tampa", "FL", "33601"), ("Jacksonville", "FL", "32099"),
    ("Houston", "TX", "77001"), ("Dallas", "TX", "75201"),
    ("Austin", "TX", "73301"), ("San Antonio", "TX", "78201"),
    ("New York", "NY", "10001"), ("Buffalo", "NY", "14201"),
    ("Los Angeles", "CA", "90001"), ("San Francisco", "CA", "94101"),
    ("San Diego", "CA", "92101"), ("Sacramento", "CA", "95801"),
    ("Chicago", "IL", "60601"), ("Springfield", "IL", "62701"),
    ("New Orleans", "LA", "70112"), ("Baton Rouge", "LA", "70801"),
    ("Phoenix", "AZ", "85001"), ("Tucson", "AZ", "85701"),
    ("Seattle", "WA", "98101"), ("Portland", "OR", "97201"),
    ("Denver", "CO", "80201"), ("Atlanta", "GA", "30301"),
    ("Charlotte", "NC", "28201"), ("Charleston", "SC", "29401"),
    ("Nashville", "TN", "37201"), ("Memphis", "TN", "38101"),
    ("Boston", "MA", "02101"), ("Hartford", "CT", "06101"),
    ("Biloxi", "MS", "39530"), ("Mobile", "AL", "36601"),
    ("Savannah", "GA", "31401"), ("Virginia Beach", "VA", "23450"),
    ("Wilmington", "NC", "28401"), ("Galveston", "TX", "77550"),
    ("Pensacola", "FL", "32501"), ("Key West", "FL", "33040"),
    ("Corpus Christi", "TX", "78401"), ("Honolulu", "HI", "96801"),
]

COASTAL_ZIPS = {"33101", "33301", "33040", "32501", "70112", "39530",
                "36601", "31401", "29401", "28401", "77550", "78401",
                "96801", "92101", "94101", "90001", "98101", "23450"}

CONSTRUCTION_TYPES = ["Frame", "Masonry", "Steel Frame", "Reinforced Concrete",
                      "Mixed", "Wood Frame", "Tilt-Up Concrete"]
OCCUPANCY_TYPES = ["Office", "Retail", "Warehouse", "Restaurant", "Manufacturing",
                   "Medical Office", "Hotel", "Multi-Family Residential",
                   "Mixed-Use", "Data Center"]
COVERAGE_TYPES = ["Property", "General Liability", "BOP", "Commercial Auto",
                  "Workers Comp", "Umbrella", "Professional Liability"]
SAFETY_EQUIPMENT = ["Sprinkler System", "Fire Alarm", "Security Cameras",
                    "Burglar Alarm", "Smoke Detectors", "Emergency Lighting",
                    "Fire Extinguishers", "Backup Generator", "Flood Barriers",
                    "Hurricane Shutters"]
LOSS_TYPES = ["Water Damage", "Fire", "Wind/Hail", "Theft", "Slip and Fall",
              "Electrical", "Vandalism", "Vehicle Impact", "Flooding",
              "Roof Collapse", "Pipe Burst", "Lightning Strike", "Mold"]

BROKER_NAMES = [
    "Marsh McLennan", "Aon Risk Solutions", "Willis Towers Watson",
    "Gallagher", "Hub International", "USI Insurance", "Lockton Companies",
    "Brown & Brown", "Acrisure", "Alliant Insurance", "NFP Corp",
    "AssuredPartners", "BroadStreet Partners", "Risk Strategies",
    "Patriot National"
]

BROKER_CONTACTS = [
    "James Mitchell", "Sarah Chen", "Robert Williams", "Maria Garcia",
    "David Thompson", "Jennifer Lee", "Michael Brown", "Emily Davis",
    "Christopher Wilson", "Amanda Martinez", "Daniel Anderson", "Lisa Taylor",
    "Matthew Johnson", "Rachel Kim", "Andrew Moore"
]


def generate_submission_id(i: int) -> str:
    return f"SUB-2026-{i:04d}"


def generate_address():
    num = random.randint(100, 9999)
    street = random.choice(STREETS)
    city, state, zip_code = random.choice(CITIES_STATES_ZIPS)
    return f"{num} {street}", city, state, zip_code


def generate_prior_losses(num_claims: int) -> list:
    losses = []
    for _ in range(num_claims):
        loss_date = datetime(2021, 1, 1) + timedelta(days=random.randint(0, 1800))
        loss_type = random.choice(LOSS_TYPES)
        if loss_type in ("Fire", "Flooding", "Roof Collapse"):
            amount = random.randint(25000, 500000)
        elif loss_type in ("Water Damage", "Pipe Burst", "Wind/Hail"):
            amount = random.randint(5000, 150000)
        else:
            amount = random.randint(1000, 50000)
        losses.append({
            "date": loss_date.strftime("%Y-%m-%d"),
            "type": loss_type,
            "incurred_amount": amount,
            "description": _loss_description(loss_type, amount),
            "status": random.choice(["Closed", "Closed", "Closed", "Open"])
        })
    return sorted(losses, key=lambda x: x["date"], reverse=True)


def _loss_description(loss_type: str, amount: int) -> str:
    descs = {
        "Water Damage": f"Water intrusion from {'roof leak' if random.random() > 0.5 else 'plumbing failure'} causing damage to {random.choice(['interior walls', 'flooring', 'electrical systems', 'inventory'])}. Remediation cost ${amount:,}.",
        "Fire": f"{'Kitchen' if random.random() > 0.5 else 'Electrical panel'} fire resulting in {random.choice(['partial', 'significant', 'extensive'])} damage to {'structure' if amount > 100000 else 'contents'}. Total incurred ${amount:,}.",
        "Wind/Hail": f"{'Hurricane' if amount > 50000 else 'Severe storm'} damage to roof and exterior. {random.choice(['Shingles torn off', 'Windows broken', 'Siding damaged'])}. Repair cost ${amount:,}.",
        "Theft": f"Break-in resulting in loss of {random.choice(['electronics', 'inventory', 'equipment', 'cash and valuables'])}. Claimed amount ${amount:,}.",
        "Slip and Fall": f"Customer/visitor {random.choice(['slip on wet floor', 'trip on uneven surface', 'fall on stairs'])}. Medical and legal costs ${amount:,}.",
        "Flooding": f"{'Flash flood' if random.random() > 0.5 else 'Storm surge'} causing {random.choice(['basement flooding', 'ground floor inundation', 'structural water damage'])}. Total loss ${amount:,}.",
        "Roof Collapse": f"Roof {'partial collapse' if amount < 200000 else 'structural failure'} due to {random.choice(['snow load', 'age deterioration', 'storm damage'])}. Rebuild cost ${amount:,}.",
    }
    return descs.get(loss_type, f"{loss_type} incident resulting in ${amount:,} in damages.")


def generate_submission_text(sub: dict) -> str:
    """Generate a realistic unstructured broker submission text block."""
    losses = sub["prior_losses"]
    loss_text = "PRIOR LOSS HISTORY (Last 5 Years):\n"
    if losses:
        loss_text += f"{'Date':<12} {'Type':<18} {'Amount':>12}  Description\n"
        loss_text += "-" * 80 + "\n"
        for l in losses:
            loss_text += f"{l['date']:<12} {l['type']:<18} ${l['incurred_amount']:>11,}  {l['description'][:60]}\n"
        total = sum(l["incurred_amount"] for l in losses)
        loss_text += f"\nTotal Incurred Losses: ${total:,} across {len(losses)} claim(s)\n"
    else:
        loss_text += "No prior losses reported in the last 5 years.\n"

    safety = ", ".join(sub["safety_equipment"]) if sub["safety_equipment"] else "None reported"

    text = f"""COMMERCIAL PROPERTY SUBMISSION
==============================
Submission ID: {sub['submission_id']}
Date Received: {sub['submission_date']}
Broker: {sub['broker_name']} ({sub['broker_contact']})
Broker Email: {sub['broker_email']}

APPLICANT INFORMATION:
Insured Name: {sub['applicant_name']}
DBA: {sub.get('dba', 'N/A')}
FEIN: {sub['fein']}
Contact: {sub['applicant_contact']}
Phone: {sub['applicant_phone']}

PROPERTY DETAILS:
Address: {sub['address']}, {sub['city']}, {sub['state']} {sub['zip_code']}
Construction Type: {sub['construction_type']}
Year Built: {sub['year_built']}
Square Footage: {sub['square_footage']:,} sq ft
Number of Stories: {sub['stories']}
Occupancy Type: {sub['occupancy_type']}
Roof Type: {sub['roof_type']}
Roof Age: {sub['roof_age']} years
Parking Spaces: {sub['parking_spaces']}

COVERAGE REQUESTED:
Coverage Type: {sub['coverage_type']}
Total Insured Value (TIV): ${sub['tiv']:,}
Requested Coverage Limit: ${sub['coverage_limit']:,}
Deductible: ${sub['deductible']:,}
Effective Date: {sub['effective_date']}
Expiration Date: {sub['expiration_date']}

SAFETY & LOSS PREVENTION:
Equipment: {safety}
Last Inspection Date: {sub['last_inspection']}
Inspection Grade: {sub['inspection_grade']}

{loss_text}
ADDITIONAL NOTES:
{sub.get('notes', 'None')}

--- END OF SUBMISSION ---
"""
    return text


def generate_submissions(n: int = 60) -> list:
    submissions = []
    for i in range(1, n + 1):
        address, city, state, zip_code = generate_address()
        year_built = random.randint(1955, 2024)
        building_age = 2026 - year_built
        broker_idx = random.randint(0, len(BROKER_NAMES) - 1)

        # Higher claim count for older buildings and coastal areas
        base_claims = random.choices([0, 1, 2, 3, 4, 5, 6, 7],
                                      weights=[20, 25, 20, 15, 10, 5, 3, 2])[0]
        if zip_code in COASTAL_ZIPS:
            base_claims = min(base_claims + random.randint(0, 2), 8)
        if building_age > 40:
            base_claims = min(base_claims + random.randint(0, 1), 8)

        sq_ft = random.randint(2000, 150000)
        tiv = random.randint(500000, 50000000)
        coverage_limit = int(tiv * random.uniform(0.7, 1.0))
        deductible = random.choice([5000, 10000, 25000, 50000, 100000, 250000])

        sub_date = datetime(2026, 1, 1) + timedelta(days=random.randint(0, 63))
        eff_date = sub_date + timedelta(days=random.randint(14, 60))

        applicant_name = random.choice([
            "Sunrise Properties LLC", "Metro Commercial Group", "Coastal Holdings Inc",
            "Pacific Ventures Corp", "Atlantic Realty Trust", "Cornerstone Enterprises",
            "Summit Property Management", "Heritage Buildings LLC", "Pinnacle Real Estate",
            "Bayfront Development Co", "Ironwood Capital Partners", "Sterling Asset Group",
            "Vanguard Properties Inc", "Beacon Hill Investments", "Trident Real Estate",
            "Sapphire Holdings Corp", "Redwood Commercial LLC", "Granite Peak Properties",
            "Emerald City Realty", "Golden Gate Ventures"
        ]) + f" ({city})"

        sub = {
            "submission_id": generate_submission_id(i),
            "submission_date": sub_date.strftime("%Y-%m-%d"),
            "broker_name": BROKER_NAMES[broker_idx],
            "broker_contact": BROKER_CONTACTS[broker_idx],
            "broker_email": BROKER_CONTACTS[broker_idx].lower().replace(" ", ".") + "@" + BROKER_NAMES[broker_idx].lower().replace(" ", "").replace("&", "") + ".com",
            "applicant_name": applicant_name,
            "dba": random.choice([None, f"{city} {random.choice(OCCUPANCY_TYPES)} Center"]),
            "fein": f"{random.randint(10,99)}-{random.randint(1000000,9999999)}",
            "applicant_contact": random.choice(["John Smith", "Jane Doe", "Robert Kim", "Maria Lopez", "David Park", "Sarah Jones"]),
            "applicant_phone": f"({random.randint(200,999)}) {random.randint(200,999)}-{random.randint(1000,9999)}",
            "address": address,
            "city": city,
            "state": state,
            "zip_code": zip_code,
            "construction_type": random.choice(CONSTRUCTION_TYPES),
            "year_built": year_built,
            "square_footage": sq_ft,
            "stories": random.randint(1, 15),
            "occupancy_type": random.choice(OCCUPANCY_TYPES),
            "roof_type": random.choice(["Built-Up", "Single-Ply", "Metal", "Tile", "Shingle", "Modified Bitumen"]),
            "roof_age": random.randint(1, min(building_age, 30)),
            "parking_spaces": random.randint(10, 500),
            "coverage_type": random.choice(COVERAGE_TYPES),
            "tiv": tiv,
            "coverage_limit": coverage_limit,
            "deductible": deductible,
            "effective_date": eff_date.strftime("%Y-%m-%d"),
            "expiration_date": (eff_date + timedelta(days=365)).strftime("%Y-%m-%d"),
            "safety_equipment": random.sample(SAFETY_EQUIPMENT, random.randint(0, 5)),
            "last_inspection": (datetime(2026, 1, 1) - timedelta(days=random.randint(30, 730))).strftime("%Y-%m-%d"),
            "inspection_grade": random.choice(["A", "A", "B", "B", "B", "C", "C", "D"]),
            "prior_losses": generate_prior_losses(base_claims),
            "notes": random.choice([
                "None",
                "Tenant is requesting expedited quote - competing offer from another carrier.",
                "Building recently renovated with new HVAC and electrical systems.",
                "Property located in flood zone AE - requires separate flood coverage.",
                "Previous carrier non-renewed due to frequency of claims.",
                "Applicant expanding operations; expects to add 2 additional locations next year.",
                "Building shares wall with adjacent restaurant - fire exposure concern.",
                "Property undergoing roof replacement - expected completion Q2 2026.",
                "Located within 1 mile of active wildfire zone per CAL FIRE maps.",
                "Insured has been with current carrier for 15+ years; shopping due to premium increase.",
            ])
        }
        submissions.append(sub)
    return submissions


def generate_external_risk_feeds() -> list:
    """Generate risk scores by zip code."""
    feeds = []
    all_zips = list(set(z for _, _, z in CITIES_STATES_ZIPS))
    for zip_code in all_zips:
        is_coastal = zip_code in COASTAL_ZIPS
        feeds.append({
            "zip_code": zip_code,
            "weather_risk_score": round(random.uniform(0.6, 1.0) if is_coastal else random.uniform(0.1, 0.6), 2),
            "hurricane_risk": "High" if is_coastal else random.choice(["Low", "Low", "Medium"]),
            "flood_zone": random.choice(["AE", "VE", "A"]) if is_coastal else random.choice(["X", "X", "X", "B", "C"]),
            "wildfire_risk": round(random.uniform(0.5, 0.9) if zip_code in {"90001", "94101", "92101", "85001", "85701"} else random.uniform(0.05, 0.3), 2),
            "crime_score": round(random.uniform(0.1, 1.0), 2),
            "earthquake_risk": round(random.uniform(0.6, 0.95) if zip_code in {"94101", "90001", "92101", "98101"} else random.uniform(0.01, 0.15), 2),
            "avg_wind_speed_mph": round(random.uniform(15, 45) if is_coastal else random.uniform(5, 20), 1),
            "annual_precipitation_inches": round(random.uniform(40, 65) if is_coastal else random.uniform(15, 45), 1),
            "data_source": "MockRiskAnalytics",
            "last_updated": "2026-03-01"
        })
    return feeds


def main():
    print("Generating mock insurance underwriting data...")

    # 1. Submissions (structured JSON + text blocks)
    submissions = generate_submissions(60)

    # Save structured JSON
    with open(f"{OUTPUT_DIR}/submissions.json", "w") as f:
        json.dump(submissions, f, indent=2)
    print(f"  -> {len(submissions)} submissions saved to submissions.json")

    # Save text blocks (simulating unstructured PDFs)
    os.makedirs(f"{OUTPUT_DIR}/submission_texts", exist_ok=True)
    for sub in submissions:
        text = generate_submission_text(sub)
        with open(f"{OUTPUT_DIR}/submission_texts/{sub['submission_id']}.txt", "w") as f:
            f.write(text)
    print(f"  -> {len(submissions)} text blocks saved to submission_texts/")

    # 2. Loss history CSV (flattened for easy ingestion)
    loss_rows = []
    for sub in submissions:
        for loss in sub["prior_losses"]:
            loss_rows.append({
                "submission_id": sub["submission_id"],
                "applicant_name": sub["applicant_name"],
                "claim_date": loss["date"],
                "claim_type": loss["type"],
                "incurred_amount": loss["incurred_amount"],
                "description": loss["description"],
                "status": loss["status"]
            })
    with open(f"{OUTPUT_DIR}/loss_history.csv", "w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=loss_rows[0].keys())
        writer.writeheader()
        writer.writerows(loss_rows)
    print(f"  -> {len(loss_rows)} loss records saved to loss_history.csv")

    # 3. External risk feeds
    risk_feeds = generate_external_risk_feeds()
    with open(f"{OUTPUT_DIR}/external_risk_feeds.csv", "w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=risk_feeds[0].keys())
        writer.writeheader()
        writer.writerows(risk_feeds)
    print(f"  -> {len(risk_feeds)} risk feed records saved to external_risk_feeds.csv")

    # 4. Submissions CSV (structured fields only, for tabular ingestion)
    sub_rows = []
    for sub in submissions:
        row = {k: v for k, v in sub.items() if k not in ("prior_losses", "notes", "dba")}
        row["safety_equipment"] = "|".join(sub["safety_equipment"])
        row["num_prior_claims"] = len(sub["prior_losses"])
        row["total_incurred_losses"] = sum(l["incurred_amount"] for l in sub["prior_losses"])
        row["notes"] = sub.get("notes", "")
        sub_rows.append(row)
    with open(f"{OUTPUT_DIR}/submissions.csv", "w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=sub_rows[0].keys())
        writer.writeheader()
        writer.writerows(sub_rows)
    print(f"  -> {len(sub_rows)} submission rows saved to submissions.csv")

    print(f"\nAll mock data generated in {OUTPUT_DIR}/")
    print(f"  submissions.json       - Full structured submissions with nested losses")
    print(f"  submissions.csv        - Flat submission records for tabular ingestion")
    print(f"  submission_texts/      - {len(submissions)} unstructured text blocks (simulated PDFs)")
    print(f"  loss_history.csv       - {len(loss_rows)} flattened claim records")
    print(f"  external_risk_feeds.csv - {len(risk_feeds)} zip-code level risk scores")


if __name__ == "__main__":
    main()
