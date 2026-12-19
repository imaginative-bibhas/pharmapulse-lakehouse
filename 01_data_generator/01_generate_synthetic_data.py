# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # PharmaPulse – 01 Synthetic Data Generator
# MAGIC
# MAGIC Simulates four source systems of a US biopharma company, dropping files into a UC volume
# MAGIC one **batch = one business day** at a time. All brand names, NPIs, NDCs and people are fictional.
# MAGIC
# MAGIC | Feed | Source system (simulated) | Format | CDC behaviour |
# MAGIC |---|---|---|---|
# MAGIC | `products` | Product master / pricing (WAC) | CSV | Initial load, then price changes every 5th batch (SCD1) |
# MAGIC | `hcps` | Customer master (healthcare professionals) | CSV | INSERT / UPDATE / DELETE with `_change_ts` (SCD2 target) |
# MAGIC | `rx_events` | Prescription data feed (IQVIA-style) | JSON lines | Status lifecycle NEW → FILLED / CANCELLED → REVERSED, plus DELETE corrections |
# MAGIC | `adverse_events` | Pharmacovigilance safety DB | JSON lines | Initial reports + follow-up versions; free-text narrative for the AI phase |
# MAGIC
# MAGIC **Real-world problems injected on purpose** (try to discover them by profiling bronze before reading this list):
# MAGIC - exact duplicate records
# MAGIC - late-arriving events (event time 1–4 days before the file's business date)
# MAGIC - out-of-order / stale updates (older `_change_ts` / `event_ts` arriving after newer ones)
# MAGIC - invalid values: blank NPI, invalid state `XX`, negative quantity, unknown NDC, event time far in the future
# MAGIC - one malformed JSON line per rx file
# MAGIC - schema evolution from batch 3: `hcps.email_consent`, `rx_events.channel`
# MAGIC - missing `serious_flag` on ~30% of adverse events (to be classified with AI later)
# MAGIC
# MAGIC **How to run:** batch 0 is the initial load. Re-run with `num_batches = 1` to land each new business day.
# MAGIC `reset = true` wipes the landing folders and state (remember to also reset bronze checkpoints/pipelines later).

# COMMAND ----------

dbutils.widgets.text("catalog", "pharmapulse")
dbutils.widgets.text("num_batches", "1")
dbutils.widgets.dropdown("reset", "false", ["false", "true"])

# COMMAND ----------

import csv
import json
import os
import random
from datetime import datetime, timedelta

CATALOG = dbutils.widgets.get("catalog").strip()
existing_catalogs = [r[0] for r in spark.sql("SHOW CATALOGS").collect()]
if CATALOG not in existing_catalogs:
    print(f"Catalog '{CATALOG}' not found, using 'workspace'.")
    CATALOG = "workspace"

BASE = f"/Volumes/{CATALOG}/landing/raw"
STATE_PATH = f"{BASE}/_state/generator_state.json"
NUM_BATCHES = int(dbutils.widgets.get("num_batches"))
RESET = dbutils.widgets.get("reset") == "true"
SEED = 42
START_DATE = datetime(2026, 1, 1)
FEEDS = ["products", "hcps", "rx_events", "adverse_events"]

print(f"Landing path: {BASE}")

# COMMAND ----------

# MAGIC %md ## Reference data

# COMMAND ----------

STATES = {
    "NY": "Northeast", "MA": "Northeast", "PA": "Northeast", "NJ": "Northeast",
    "FL": "South", "GA": "South", "TX": "South", "NC": "South",
    "IL": "Midwest", "OH": "Midwest", "MI": "Midwest", "MN": "Midwest",
    "CA": "West", "WA": "West", "AZ": "West", "CO": "West",
}
REGION_CODE = {"Northeast": "NE", "South": "SO", "Midwest": "MW", "West": "WE"}

SPECIALTY_TA = {
    "Cardiology": ["Cardiovascular"],
    "Endocrinology": ["Diabetes"],
    "Neurology": ["Neurology"],
    "Oncology": ["Oncology"],
    "Rheumatology": ["Immunology"],
    "Psychiatry": ["Psychiatry"],
    "Internal Medicine": ["Cardiovascular", "Diabetes"],
    "Family Medicine": ["Cardiovascular", "Diabetes", "Psychiatry"],
}
SPECIALTY_WEIGHTS = [12, 10, 10, 8, 8, 10, 22, 20]

FIRST_NAMES = ["James", "Mary", "Robert", "Patricia", "John", "Jennifer", "Michael", "Linda", "David", "Elizabeth",
               "Priya", "Arjun", "Ananya", "Rahul", "Wei", "Mei", "Carlos", "Maria", "Ahmed", "Fatima",
               "Daniel", "Sarah", "Kevin", "Laura", "Brian", "Emily", "Raj", "Neha", "Omar", "Sofia"]
LAST_NAMES = ["Smith", "Johnson", "Williams", "Brown", "Jones", "Garcia", "Miller", "Davis", "Martinez", "Lopez",
              "Patel", "Shah", "Iyer", "Reddy", "Chen", "Wang", "Nguyen", "Kim", "Khan", "Hassan",
              "Wilson", "Anderson", "Taylor", "Thomas", "Moore", "Clark", "Lewis", "Walker", "Hall", "Young"]

# (brand, generic, therapeutic_area, strength, dosage_form, list_price per unit in USD) – fictional brands
PRODUCTS = [
    ("Cardiozen", "atorvastatin", "Cardiovascular", "20 mg", "Tablet", 4.10),
    ("Vasorel", "lisinopril", "Cardiovascular", "10 mg", "Tablet", 1.20),
    ("Glucovia", "metformin ER", "Diabetes", "500 mg", "Tablet", 0.90),
    ("Insulyx", "insulin glargine", "Diabetes", "100 U/mL", "Injection", 98.00),
    ("Neurexa", "levetiracetam", "Neurology", "500 mg", "Tablet", 2.50),
    ("Migrafen", "sumatriptan", "Neurology", "50 mg", "Tablet", 6.00),
    ("Oncotrex", "capecitabine", "Oncology", "500 mg", "Tablet", 45.00),
    ("Onkavia", "letrozole", "Oncology", "2.5 mg", "Tablet", 3.50),
    ("Immunara", "adalimumab biosimilar", "Immunology", "40 mg/0.8 mL", "Injection", 2900.00),
    ("Rheumax", "methotrexate", "Immunology", "2.5 mg", "Tablet", 0.80),
    ("Calmora", "sertraline", "Psychiatry", "50 mg", "Tablet", 1.10),
    ("Serenix", "quetiapine", "Psychiatry", "100 mg", "Tablet", 1.70),
]
PAYERS, PAYER_WEIGHTS = ["Commercial", "Medicare", "Medicaid", "Cash"], [55, 25, 15, 5]
CHANNELS = ["Retail", "Mail Order", "Specialty"]

TA_SYMPTOMS = {
    "Cardiovascular": ["muscle pain", "elevated liver enzymes", "persistent dry cough", "dizziness on standing"],
    "Diabetes": ["low blood sugar episodes", "stomach upset", "injection site swelling", "diarrhea"],
    "Neurology": ["drowsiness", "mood changes", "chest tightness", "tingling in the hands"],
    "Oncology": ["hand-foot syndrome", "severe fatigue", "joint pain", "low white blood cell count"],
    "Immunology": ["injection site reaction", "recurrent infections", "mouth ulcers", "shortness of breath"],
    "Psychiatry": ["insomnia", "weight gain", "restlessness", "blurred vision"],
}
GENERIC_SYMPTOMS = ["headache", "nausea", "skin rash", "fatigue", "vomiting", "itching"]
SERIOUS_OUTCOMES = ["was hospitalized for observation", "was admitted to the ICU",
                    "required an emergency department visit and IV fluids",
                    "had a life-threatening reaction requiring epinephrine"]
NONSERIOUS_OUTCOMES = ["recovered without intervention", "recovered after a dose reduction",
                       "continued therapy with mild symptoms", "improved after the drug was discontinued"]
AE_TEMPLATES = [
    "A {age} year old {sex} started {brand} ({generic}) {strength}. About {n} days later the patient reported {s1} and {s2}. The patient {outcome}.",
    "Reporter states the patient developed {s1} after taking {brand} {strength}; {s2} was also noted. The patient {outcome}.",
    "{S1} and {s2} reported {n} days after initiating {generic}. Per the reporter, the patient {outcome}.",
    "Pt on {brand} x {n} days c/o {s1}, also {s2}. Pt {outcome}.",
]
SEX_WORD = {"F": "female", "M": "male", "U": "patient of unspecified sex"}

# COMMAND ----------

# MAGIC %md ## Helpers

# COMMAND ----------

def fmt_ts(d):
    return d.strftime("%Y-%m-%dT%H:%M:%S.") + f"{d.microsecond // 1000:03d}Z"

def parse_ts(s):
    return datetime.strptime(s[:19], "%Y-%m-%dT%H:%M:%S")

def rand_time(rng, day, after=None):
    t = day + timedelta(seconds=rng.randint(0, 86399), milliseconds=rng.randint(0, 999))
    if after is not None and t <= after:
        t = after + timedelta(minutes=rng.randint(1, 120))
    return t

def init_state():
    return {"batch_no": 0, "next_npi": 1234500000, "rx_seq": 0, "ae_seq": 0,
            "products": {}, "hcps": {}, "hcp_ts": {}, "rx": {}, "ae": {}}

def load_state():
    if os.path.exists(STATE_PATH):
        with open(STATE_PATH) as f:
            return json.load(f)
    return None

def save_state(st):
    os.makedirs(os.path.dirname(STATE_PATH), exist_ok=True)
    with open(STATE_PATH, "w") as f:
        json.dump(st, f)

def write_jsonl(path, rows, extra_lines=()):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "w") as f:
        for r in rows:
            f.write(json.dumps(r) + "\n")
        for line in extra_lines:
            f.write(line + "\n")

def write_csv(path, rows, fieldnames):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=fieldnames, extrasaction="ignore")
        w.writeheader()
        w.writerows(rows)

# COMMAND ----------

# MAGIC %md ## Feed generators

# COMMAND ----------

def gen_products(st, rng, b, day):
    rows = []
    if b == 0:
        for i, (brand, generic, ta, strength, form, price) in enumerate(PRODUCTS, start=1):
            ndc = f"71234-{i:04d}-01"
            rec = {"ndc": ndc, "brand_name": brand, "generic_name": generic, "therapeutic_area": ta,
                   "strength": strength, "dosage_form": form, "list_price": price,
                   "effective_date": day.date().isoformat()}
            st["products"][ndc] = rec
            rows.append({**rec, "_change_ts": fmt_ts(day)})
    elif b % 5 == 0:  # periodic WAC price increase on 2 products
        for ndc in rng.sample(sorted(st["products"]), 2):
            rec = st["products"][ndc]
            rec["list_price"] = round(rec["list_price"] * rng.uniform(1.03, 1.09), 2)
            rec["effective_date"] = day.date().isoformat()
            rows.append({**rec, "_change_ts": fmt_ts(rand_time(rng, day))})
    return rows


def new_hcp(st, rng):
    st["next_npi"] += rng.randint(1, 97)
    first, last = rng.choice(FIRST_NAMES), rng.choice(LAST_NAMES)
    state = rng.choice(sorted(STATES))
    region = STATES[state]
    return {"npi": str(st["next_npi"]), "first_name": first, "last_name": last,
            "email": f"{first.lower()}.{last.lower()}{rng.randint(1, 99)}@clinic.example.com",
            "specialty": rng.choices(list(SPECIALTY_TA), weights=SPECIALTY_WEIGHTS)[0],
            "state": state, "region": region,
            "territory_id": f"{REGION_CODE[region]}-{rng.randint(1, 4):02d}", "status": "ACTIVE"}


def gen_hcps(st, rng, b, day):
    rows = []

    def emit(rec, op, change_ts):
        if b >= 3 and "email_consent" not in rec:          # schema evolution
            rec["email_consent"] = rng.choice(["Y", "N"])
        return {**rec, "_op": op, "_change_ts": fmt_ts(change_ts)}

    # inserts
    for _ in range(500 if b == 0 else 15):
        rec = new_hcp(st, rng)
        cts = rand_time(rng, day)
        st["hcps"][rec["npi"]] = rec
        st["hcp_ts"][rec["npi"]] = fmt_ts(cts)
        rows.append(emit(rec, "INSERT", cts))

    if b > 0:
        active = sorted(n for n, r in st["hcps"].items() if r["status"] == "ACTIVE")
        updated = rng.sample(active, min(40, len(active)))
        for npi in updated:
            rec = st["hcps"][npi]
            change = rng.choices(["relocate", "email", "territory", "specialty", "inactive"],
                                 weights=[30, 30, 20, 10, 10])[0]
            if change == "relocate":
                rec["state"] = rng.choice(sorted(STATES))
                rec["region"] = STATES[rec["state"]]
                rec["territory_id"] = f"{REGION_CODE[rec['region']]}-{rng.randint(1, 4):02d}"
            elif change == "email":
                rec["email"] = f"{rec['first_name'].lower()}.{rec['last_name'].lower()}@health{rng.randint(1, 50)}.example.org"
            elif change == "territory":
                rec["territory_id"] = f"{REGION_CODE[rec['region']]}-{rng.randint(1, 4):02d}"
            elif change == "specialty":
                rec["specialty"] = rng.choice(list(SPECIALTY_TA))
            else:
                rec["status"] = "INACTIVE"
            cts = rand_time(rng, day, after=parse_ts(st["hcp_ts"][npi]))
            st["hcp_ts"][npi] = fmt_ts(cts)
            rows.append(emit(rec, "UPDATE", cts))

        # deletes (e.g. HCP opted out / record purged)
        remaining = sorted(set(st["hcps"]) - set(updated))
        for npi in rng.sample(remaining, 3):
            rec = st["hcps"].pop(npi)
            cts = rand_time(rng, day, after=parse_ts(st["hcp_ts"].pop(npi)))
            rows.append(emit(dict(rec), "DELETE", cts))

        # stale out-of-order updates: older change_ts than what we already sent
        for npi in rng.sample(updated, 2):
            stale = dict(st["hcps"][npi])
            stale["email"] = "old.address@legacy.example.net"
            rows.append(emit(stale, "UPDATE", parse_ts(st["hcp_ts"][npi]) - timedelta(days=10)))

    # dirty rows: blank NPI, invalid state
    for _ in range(2):
        bad = dict(rng.choice(rows)); bad["npi"] = ""; rows.append(bad)
    for _ in range(2):
        bad = dict(rng.choice(rows)); bad["state"] = "XX"; rows.append(bad)
    # exact duplicates
    rows.extend(dict(r) for r in rng.sample(rows, 2))
    rng.shuffle(rows)
    return rows


def pick_ndc(st, rng, specialty):
    tas = SPECIALTY_TA[specialty]
    candidates = sorted(n for n, p in st["products"].items() if p["therapeutic_area"] in tas)
    if candidates and rng.random() < 0.75:
        return rng.choice(candidates)
    return rng.choice(sorted(st["products"]))


def gen_rx(st, rng, b, day):
    rows = []

    def rx_row(rec, status, ets, op):
        row = {k: v for k, v in rec.items() if k not in ("status", "last_ts")}
        row.update({"status": status, "event_ts": fmt_ts(ets), "_op": op})
        return row

    # 1) lifecycle transitions on existing prescriptions (done before new ones, so times stay ordered)
    if b > 0:
        open_new = sorted(k for k, v in st["rx"].items() if v["status"] == "NEW")
        for rid in rng.sample(open_new, min(300, len(open_new))):
            v = st["rx"][rid]
            status = "FILLED" if rng.random() < 0.8 else "CANCELLED"
            ets = rand_time(rng, day, after=parse_ts(v["last_ts"]))
            rows.append(rx_row(v, status, ets, "UPDATE"))
            v["status"], v["last_ts"] = status, fmt_ts(ets)

        filled = sorted(k for k, v in st["rx"].items() if v["status"] == "FILLED")
        for rid in rng.sample(filled, min(40, len(filled))):
            v = st["rx"][rid]
            ets = rand_time(rng, day, after=parse_ts(v["last_ts"]))
            rows.append(rx_row(v, "REVERSED", ets, "UPDATE"))
            v["status"], v["last_ts"] = "REVERSED", fmt_ts(ets)

        # data-correction deletes
        for rid in rng.sample(sorted(st["rx"]), 5):
            v = st["rx"].pop(rid)
            rows.append(rx_row(v, v["status"], rand_time(rng, day, after=parse_ts(v["last_ts"])), "DELETE"))

        # stale, out-of-order events: an old NEW status arriving after the rx was already FILLED
        filled = sorted(k for k, v in st["rx"].items() if v["status"] == "FILLED")
        for rid in rng.sample(filled, min(10, len(filled))):
            v = st["rx"][rid]
            rows.append(rx_row(v, "NEW", parse_ts(v["last_ts"]) - timedelta(days=2), "UPDATE"))

    # 2) new prescriptions
    active = sorted(n for n, r in st["hcps"].items() if r["status"] == "ACTIVE")
    for _ in range(3000 if b == 0 else 800):
        st["rx_seq"] += 1
        npi = rng.choice(active)
        ndc = pick_ndc(st, rng, st["hcps"][npi]["specialty"])
        p = st["products"][ndc]
        injectable = p["dosage_form"] == "Injection"
        qty = rng.choice([1, 2, 3]) if injectable else rng.choice([30, 60, 90])
        rec = {"rx_id": f"RX{st['rx_seq']:08d}", "npi": npi, "ndc": ndc,
               "patient_token": f"PT{rng.randint(1, 200000):07d}", "quantity": qty,
               "days_supply": 30 if injectable else qty,
               "payer": rng.choices(PAYERS, weights=PAYER_WEIGHTS)[0],
               "wac_amount": round(p["list_price"] * qty, 2)}
        if b >= 3:                                          # schema evolution
            rec["channel"] = rng.choice(CHANNELS)
        ets = rand_time(rng, day)
        if b > 0 and rng.random() < 0.05:                   # late arrival
            ets -= timedelta(days=rng.randint(1, 4))
        rows.append(rx_row(rec, "NEW", ets, "INSERT"))
        status, last = "NEW", ets
        if rng.random() < 0.7:                              # filled same day, same file
            last = ets + timedelta(minutes=rng.randint(30, 600))
            status = "FILLED"
            rows.append(rx_row(rec, "FILLED", last, "UPDATE"))
        st["rx"][rec["rx_id"]] = {**rec, "status": status, "last_ts": fmt_ts(last)}

    # keep state small: terminal statuses won't change again
    st["rx"] = {k: v for k, v in st["rx"].items() if v["status"] not in ("CANCELLED", "REVERSED")}

    # 3) dirty rows (same rx_id as a real record -> they will corrupt silver if not caught!)
    for _ in range(max(5, len(rows) // 50)):
        bad = dict(rng.choice(rows))
        kind = rng.choice(["null_npi", "neg_qty", "bad_ndc", "future_ts"])
        if kind == "null_npi":
            bad["npi"] = None
        elif kind == "neg_qty":
            bad["quantity"] = -bad["quantity"]
        elif kind == "bad_ndc":
            bad["ndc"] = "00000-0000-00"
        else:
            bad["event_ts"] = fmt_ts(day + timedelta(days=400))
        rows.append(bad)

    rows.extend(dict(r) for r in rng.sample(rows, len(rows) * 3 // 100))   # ~3% exact duplicates
    rng.shuffle(rows)
    malformed = [f'{{"rx_id": "RX{st["rx_seq"]:08d}", "status": "FILLED", "event_ts": "{fmt_ts(day)}", "npi": ']
    return rows, malformed


def gen_ae(st, rng, b, day):
    rows = []
    active = sorted(n for n, r in st["hcps"].items() if r["status"] == "ACTIVE")
    for _ in range(100 if b == 0 else 40):
        if b > 0 and st["ae"] and rng.random() < 0.10:      # follow-up report on an existing case
            rec = st["ae"][rng.choice(sorted(st["ae"]))]
            rec["report_version"] += 1
            serious = rng.random() < 0.3
            rec["narrative"] += f" Follow-up v{rec['report_version']}: the patient " + \
                rng.choice(SERIOUS_OUTCOMES if serious else NONSERIOUS_OUTCOMES) + "."
            if serious:
                rec["serious_flag"] = "Y"
            rec["received_ts"] = fmt_ts(rand_time(rng, day))
            rows.append(dict(rec))
            continue

        st["ae_seq"] += 1
        ndc = rng.choice(sorted(st["products"]))
        p = st["products"][ndc]
        reporter = rng.choices(["HCP", "Patient", "Literature"], weights=[60, 35, 5])[0]
        serious = rng.random() < 0.2
        age = rng.choice(["18-30", "31-45", "46-60", "61-75", "75+"])
        sex = rng.choice(["F", "M", "U"])
        s1, s2 = rng.sample(TA_SYMPTOMS[p["therapeutic_area"]] + GENERIC_SYMPTOMS, 2)
        narrative = rng.choice(AE_TEMPLATES).format(
            age=age, sex=SEX_WORD[sex], brand=p["brand_name"], generic=p["generic_name"],
            strength=p["strength"], n=rng.randint(2, 30), s1=s1, S1=s1.capitalize(), s2=s2,
            outcome=rng.choice(SERIOUS_OUTCOMES if serious else NONSERIOUS_OUTCOMES))
        rec = {"ae_id": f"AE-2026-{st['ae_seq']:06d}", "report_version": 1,
               "received_ts": fmt_ts(rand_time(rng, day)), "ndc": ndc, "product_name": p["brand_name"],
               "reporter_type": reporter, "reporter_npi": rng.choice(active) if reporter == "HCP" else None,
               "patient_age_band": age, "patient_sex": sex,
               "event_onset_date": (day - timedelta(days=rng.randint(1, 30))).date().isoformat(),
               "narrative": narrative,
               "serious_flag": ("Y" if serious else "N") if rng.random() < 0.7 else None}
        st["ae"][rec["ae_id"]] = rec
        rows.append(dict(rec))

    while len(st["ae"]) > 300:                              # keep only recent cases for follow-ups
        st["ae"].pop(next(iter(st["ae"])))
    return rows

# COMMAND ----------

# MAGIC %md ## Run

# COMMAND ----------

if RESET:
    for sub in FEEDS + ["_state"]:
        try:
            dbutils.fs.rm(f"{BASE}/{sub}", True)
        except Exception:
            pass
    print("Landing zone reset.")

st = (None if RESET else load_state()) or init_state()

HCP_COLS = ["npi", "first_name", "last_name", "email", "specialty", "state", "region",
            "territory_id", "status", "_op", "_change_ts"]
PRODUCT_COLS = ["ndc", "brand_name", "generic_name", "therapeutic_area", "strength", "dosage_form",
                "list_price", "effective_date", "_change_ts"]

for _ in range(NUM_BATCHES):
    b = st["batch_no"]
    rng = random.Random(SEED + b)
    day = START_DATE + timedelta(days=b)
    tag = f"batch_{b:03d}_{day.strftime('%Y%m%d')}"

    products = gen_products(st, rng, b, day)
    hcps = gen_hcps(st, rng, b, day)
    rx, malformed = gen_rx(st, rng, b, day)
    ae = gen_ae(st, rng, b, day)

    if products:
        write_csv(f"{BASE}/products/products_{tag}.csv", products, PRODUCT_COLS)
    write_csv(f"{BASE}/hcps/hcps_{tag}.csv", hcps, HCP_COLS + (["email_consent"] if b >= 3 else []))
    write_jsonl(f"{BASE}/rx_events/rx_events_{tag}.json", rx, malformed)
    write_jsonl(f"{BASE}/adverse_events/adverse_events_{tag}.json", ae)

    st["batch_no"] += 1
    save_state(st)
    print(f"{tag}: products={len(products)}, hcps={len(hcps)}, rx_events={len(rx)}+{len(malformed)} malformed, adverse_events={len(ae)}")

print(f"\nNext batch to generate: {st['batch_no']}")

# COMMAND ----------

# MAGIC %md ## Peek at what landed

# COMMAND ----------

for feed in FEEDS:
    try:
        files = dbutils.fs.ls(f"{BASE}/{feed}")
        print(f"{feed:16s} {len(files):3d} file(s), latest: {files[-1].name}")
    except Exception:
        print(f"{feed:16s} no files yet")

# COMMAND ----------

display(spark.read.json(f"{BASE}/rx_events").groupBy("status", "_op").count().orderBy("status", "_op"))
