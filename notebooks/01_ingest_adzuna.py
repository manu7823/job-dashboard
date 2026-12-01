# Databricks notebook source
# MAGIC %md
# MAGIC # 01 - Ingest from the Adzuna API (DACH)
# MAGIC
# MAGIC Pulls live marketing-job postings for **Germany, Austria and
# MAGIC Switzerland** and caches every raw response verbatim to a Unity
# MAGIC Catalog volume.
# MAGIC
# MAGIC
# MAGIC

# COMMAND ----------

# MAGIC %md ## Configuration

# COMMAND ----------

CAT    = "jobs"
BRONZE = f"{CAT}.marketing_bronze"
VOL    = f"/Volumes/{CAT}/marketing_bronze/raw"

BASE = "https://api.adzuna.com/v1/api/jobs"

COUNTRIES = ["de", "at", "ch"]

# Brand searches run first and go deepest: if the API limit stops a
# run, the searches that matter most are already cached.
BRAND_ROLES = [
    "brand manager",
    "brand marketing",
    "brand strategy",
    "brand communication",
    "markenführung",
    "markenkommunikation",
]

MARKETING_ROLES = [
    "marketing manager",
    "product marketing",
    "trade marketing",
    "performance marketing",
    "online marketing",
    "content marketing",
    "social media manager",
    "crm marketing",
    "unternehmenskommunikation",
    "employer branding",
]

ROLES = BRAND_ROLES + MARKETING_ROLES

# 50 results per page. Worst case over three countries:
# 3 * (6 * 45 + 10 * 20) = 1,410 requests.
BRAND_MAX_PAGES     = 45
MARKETING_MAX_PAGES = 20

MAX_PAGES = {
    **{r: BRAND_MAX_PAGES for r in BRAND_ROLES},
    **{r: MARKETING_MAX_PAGES for r in MARKETING_ROLES},
}

# COMMAND ----------

# MAGIC %md ## Credentials 
# MAGIC

# COMMAND ----------

import json, pathlib

_c = json.loads(pathlib.Path(
    f"/Volumes/{CAT}/bronze/conf/adzuna.json").read_text())

APP_ID, APP_KEY = _c["app_id"], _c["app_key"]
assert APP_ID and APP_KEY, "credentials file is empty"

# COMMAND ----------

# MAGIC %md ## Verify the country endpoints
# MAGIC

# COMMAND ----------

import requests

for c in COUNTRIES:
    r = requests.get(
        f"{BASE}/{c}/search/1",
        params={"app_id": APP_ID, "app_key": APP_KEY,
                "results_per_page": 5, "what": "brand manager",
                "content-type": "application/json"}, timeout=30)
    print(f"{c}: HTTP {r.status_code}  "
          f"{r.json().get('count') if r.ok else r.text[:80]}")

# COMMAND ----------

# MAGIC %md ## Pulling the actual data

# COMMAND ----------

import time, datetime, random

RETRIES = 7      # 7 attempts with the backoff below spans ~2 minutes
PACE    = 1.0    # seconds between successful calls

def backoff(attempt):
     return min(30, 2 ** attempt) * (0.5 + random.random())

TODAY = datetime.date.today().isoformat()
pathlib.Path(VOL).mkdir(parents=True, exist_ok=True)

calls_made = 0
cache_hits = 0


def slug(s):
    """ASCII file names: the search itself keeps its umlauts."""
    for a, b in [("ä", "ae"), ("ö", "oe"), ("ü", "ue"), ("ß", "ss")]:
        s = s.replace(a, b)
    return s.replace(" ", "-")


def fetch(country, role, page):
    global calls_made, cache_hits

    fname = f"{country}__{slug(role)}__p{page}__{TODAY}.json"
    path = pathlib.Path(VOL) / fname

    if path.exists():
        cache_hits += 1
        return json.loads(path.read_text())

    params = {
        "app_id": APP_ID,
        "app_key": APP_KEY,
        "results_per_page": 50,
        "what": role,
        "content-type": "application/json",
    }

 
    RETRY_STATUS = {429, 500, 502, 503, 504}

    for attempt in range(RETRIES):
        try:
            r = requests.get(f"{BASE}/{country}/search/{page}",
                             params=params, timeout=30)
        except requests.exceptions.RequestException as e:
            # connection reset / read timeout - same treatment
            wait = backoff(attempt)
            print(f"  {type(e).__name__}, sleeping {wait:.1f}s")
            time.sleep(wait)
            continue

        if r.status_code in RETRY_STATUS:
            # honour Retry-After when the server sends one
            ra = r.headers.get("Retry-After")
            wait = float(ra) if ra and ra.isdigit() else backoff(attempt)
            print(f"  {r.status_code}, sleeping {wait:.1f}s "
                  f"(attempt {attempt + 1}/{RETRIES})")
            time.sleep(wait)
            continue

        if r.status_code == 410:                 # past the last page
            return {"results": [], "count": 0}

        r.raise_for_status()
        path.write_text(r.text)                  # cache before parsing
        calls_made += 1
        time.sleep(PACE)                         # be polite
        return r.json()

    raise RuntimeError(
        f"gave up on {country}/{role}/p{page} after {RETRIES} attempts")


# COMMAND ----------

# MAGIC %md
# MAGIC ##Load

# COMMAND ----------

summary = []
capped  = []

for country in COUNTRIES:
    for role in ROLES:
        for page in range(1, MAX_PAGES[role] + 1):
            data  = fetch(country, role, page)
            n     = len(data.get("results", []))
            total = data.get("count", 0)

            if page == 1:
                summary.append((country, role, total))
                print(f"{country}  {role:28} "
                      f"total={total:6} page1={n}")

            if n < 50:
                break
        else:
            # every allowed page was full
            if total > MAX_PAGES[role] * 50:
                capped.append((country, role, total))

print(f"\nAPI calls made this run : {calls_made}")
print(f"Served from cache       : {cache_hits}")

if capped:
    print("\nSearches cut off by the page limit (results are a sample):")
    for country, role, total in capped:
        print(f"  {country}  {role:28} "
              f"{MAX_PAGES[role] * 50:,} of {total:,}")
