# Databricks notebook source
# MAGIC %md
# MAGIC # 05 - Gold: the tables that become the website
# MAGIC
# MAGIC Every table here is built only from fields the API actually fills
# MAGIC reliably: title, company, city, id, created date.

# COMMAND ----------

CAT    = "jobs"
SILVER = f"{CAT}.marketing_silver"
GOLD   = f"{CAT}.marketing_gold"

from pyspark.sql import functions as F
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {GOLD}")

p = spark.table(f"{SILVER}.postings")
p.createOrReplaceTempView("postings")
spark.table(f"{SILVER}.posting_skills") \
     .createOrReplaceTempView("posting_skills")

# COMMAND ----------

# MAGIC %md ## 1. Market summary - the headline numbers

# COMMAND ----------

spark.sql(f"""
CREATE OR REPLACE TABLE {GOLD}.market_summary AS
SELECT
  current_date()                              AS snapshot_date,
  COUNT(*)                                    AS live_postings,
  COUNT(DISTINCT company)                     AS employers,
  ROUND(AVG(age_days), 1)                     AS avg_age_days,
  percentile_approx(age_days, 0.5)            AS median_age_days,
  ROUND(100 * AVG(CASE WHEN age_days > 7  THEN 1 ELSE 0 END), 1)
                                              AS pct_over_7d,
  ROUND(100 * AVG(CASE WHEN age_days > 30 THEN 1 ELSE 0 END), 1)
                                              AS pct_over_30d,
  ROUND(100 * AVG(CASE WHEN age_days > 60 THEN 1 ELSE 0 END), 1)
                                              AS pct_over_60d,
  ROUND(100 * AVG(CASE WHEN age_days > 90 THEN 1 ELSE 0 END), 1)
                                              AS pct_over_90d,
  ROUND(100 * AVG(CASE WHEN is_agency THEN 1 ELSE 0 END), 1)
                                              AS pct_agency,
  ROUND(100 * AVG(CASE WHEN language = 'en' THEN 1 ELSE 0 END), 1)
                                              AS pct_english
FROM postings
""")

display(spark.table(f"{GOLD}.market_summary"))

# COMMAND ----------

# MAGIC %md ## 2. Age distribution - the main chart

# COMMAND ----------

spark.sql(f"""
CREATE OR REPLACE TABLE {GOLD}.age_distribution AS
SELECT
  bucket,
  sort_key,
  COUNT(*) AS n_postings,
  ROUND(100.0 * COUNT(*) / SUM(COUNT(*)) OVER (), 1) AS pct
FROM (
  SELECT CASE
    WHEN age_days <=  7 THEN '0-7 days'
    WHEN age_days <= 14 THEN '8-14 days'
    WHEN age_days <= 30 THEN '15-30 days'
    WHEN age_days <= 60 THEN '31-60 days'
    WHEN age_days <= 90 THEN '61-90 days'
    -- the top bucket is now bounded: 03 drops anything over a year,
    -- so "90+" cannot hide a 900-day advert any more
    WHEN age_days <= 180 THEN '91-180 days'
    ELSE '181-365 days' END AS bucket,
    CASE
    WHEN age_days <=  7 THEN 1
    WHEN age_days <= 14 THEN 2
    WHEN age_days <= 30 THEN 3
    WHEN age_days <= 60 THEN 4
    WHEN age_days <= 90 THEN 5
    WHEN age_days <= 180 THEN 6
    ELSE 7 END AS sort_key
  FROM postings)
GROUP BY bucket, sort_key
ORDER BY sort_key
""")

display(spark.table(f"{GOLD}.age_distribution"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Staleness by employer
# MAGIC Who is advertising roles that have been open for months.
# MAGIC Minimum 5 postings so one unlucky company is not the story.

# COMMAND ----------

spark.sql(f"""
CREATE OR REPLACE TABLE {GOLD}.stale_by_company AS
SELECT
  company,
  is_agency,
  COUNT(*)                          AS n_postings,
  ROUND(AVG(age_days), 1)           AS avg_age_days,
  MAX(age_days)                     AS oldest_days,
  ROUND(100 * AVG(CASE WHEN age_days > 60 THEN 1 ELSE 0 END), 1)
                                    AS pct_over_60d
FROM postings
GROUP BY company, is_agency
HAVING COUNT(*) >= 5
ORDER BY avg_age_days DESC
""")

display(spark.table(f"{GOLD}.stale_by_company").limit(30))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Agencies vs direct employers
# MAGIC A clean two-bar comparison, and usually a real difference.

# COMMAND ----------

spark.sql(f"""
CREATE OR REPLACE TABLE {GOLD}.agency_comparison AS
SELECT
  CASE WHEN is_agency THEN 'Recruitment agency'
       ELSE 'Direct employer' END        AS poster_type,
  COUNT(*)                               AS n_postings,
  ROUND(100.0 * COUNT(*) / SUM(COUNT(*)) OVER (), 1) AS pct,
  ROUND(AVG(age_days), 1)                AS avg_age_days,
  percentile_approx(age_days, 0.5)       AS median_age_days,
  ROUND(100 * AVG(CASE WHEN age_days > 60 THEN 1 ELSE 0 END), 1)
                                         AS pct_over_60d
FROM postings
GROUP BY is_agency
""")

display(spark.table(f"{GOLD}.agency_comparison"))

# COMMAND ----------

# MAGIC %md ## 5. Role and seniority breakdown

# COMMAND ----------

spark.sql(f"""
CREATE OR REPLACE TABLE {GOLD}.role_breakdown AS
SELECT
  role_family,
  seniority,
  COUNT(*)                     AS n_postings,
  ROUND(AVG(age_days), 1)      AS avg_age_days,
  percentile_approx(age_days, 0.5)          AS median_age_days,
  ROUND(100 * AVG(CASE WHEN age_days > 7  THEN 1 ELSE 0 END), 1)
                               AS pct_over_7d,
  ROUND(100 * AVG(CASE WHEN age_days > 30 THEN 1 ELSE 0 END), 1)
                               AS pct_over_30d,
  ROUND(100 * AVG(CASE WHEN age_days > 60 THEN 1 ELSE 0 END), 1)
                               AS pct_over_60d,
  ROUND(100 * AVG(CASE WHEN age_days > 90 THEN 1 ELSE 0 END), 1)
                               AS pct_over_90d,
  ROUND(100 * AVG(CASE WHEN language = 'en' THEN 1 ELSE 0 END), 1)
                               AS pct_english
FROM postings
WHERE role_family <> 'other'
GROUP BY role_family, seniority
ORDER BY n_postings DESC
""")

display(spark.table(f"{GOLD}.role_breakdown"))

# COMMAND ----------

# MAGIC %md
# MAGIC ### The junior question
# MAGIC Directly relevant to you, and to most of your audience.

# COMMAND ----------

display(spark.sql("""
SELECT seniority,
       COUNT(*) AS n,
       ROUND(100.0 * COUNT(*) / SUM(COUNT(*)) OVER (), 1) AS pct,
       ROUND(AVG(age_days), 1) AS avg_age_days
FROM postings
GROUP BY seniority
ORDER BY n DESC
"""))

# COMMAND ----------

# MAGIC %md ## 6. City breakdown

# COMMAND ----------

spark.sql(f"""
CREATE OR REPLACE TABLE {GOLD}.city_breakdown AS
SELECT
  country,
  city,
  COUNT(*)                                                AS n_postings,
  ROUND(AVG(age_days), 1)                                 AS avg_age_days,
  ROUND(100 * AVG(CASE WHEN language = 'en' THEN 1 ELSE 0 END), 1)
                                                          AS pct_english,
  ROUND(100 * AVG(CASE WHEN is_agency THEN 1 ELSE 0 END), 1)
                                                          AS pct_agency
FROM postings
GROUP BY country, city
ORDER BY n_postings DESC
""")

display(spark.table(f"{GOLD}.city_breakdown"))

# COMMAND ----------

spark.sql(f"""
CREATE OR REPLACE TABLE {GOLD}.city_role_breakdown AS
SELECT
  country,
  city,
  role_family,
  COUNT(*)                AS n_postings,
  ROUND(AVG(age_days), 1) AS avg_age_days,
  ROUND(100 * AVG(CASE WHEN language = 'en' THEN 1 ELSE 0 END), 1)
                           AS pct_english,
  ROUND(100 * AVG(CASE WHEN is_agency THEN 1 ELSE 0 END), 1)
                           AS pct_agency
FROM postings
GROUP BY country, city, role_family
HAVING COUNT(*) >= 1
ORDER BY n_postings DESC
""")

print(spark.table(f"{GOLD}.city_role_breakdown").count(), "rows")
display(spark.table(f"{GOLD}.city_role_breakdown").limit(20))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 7. Skill mentions 
# MAGIC Label every chart from this table as *"mentioned in title or first
# MAGIC paragraph"*. It is not the same as *"required"* and you must not let
# MAGIC a reader assume it is.

# COMMAND ----------

spark.sql(f"""
CREATE OR REPLACE TABLE {GOLD}.skill_demand AS
WITH total AS (SELECT COUNT(*) AS n FROM postings)
SELECT
  s.skill,
  MAX(s.skill_category)                        AS skill_category,
  COUNT(DISTINCT s.posting_id)                 AS n_postings,
  ROUND(100.0 * COUNT(DISTINCT s.posting_id)
        / MAX(t.n), 1)                         AS pct_postings,
  ROUND(AVG(s.age_days), 1)                    AS avg_age_days,
  current_date()                               AS snapshot_date
FROM posting_skills s CROSS JOIN total t
GROUP BY s.skill
ORDER BY n_postings DESC
""")

display(spark.table(f"{GOLD}.skill_demand").limit(40))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 7a. Skills per role family
# MAGIC

# COMMAND ----------


spark.sql(f"""
CREATE OR REPLACE TABLE {GOLD}.skill_by_role AS
WITH fam AS (
  SELECT role_family, COUNT(*) AS n_fam
  FROM postings GROUP BY role_family
)
SELECT
  s.role_family,
  s.skill,
  MAX(s.skill_category)                       AS skill_category,
  COUNT(DISTINCT s.posting_id)                AS n_postings,
  MAX(f.n_fam)                                AS role_postings,
  ROUND(100.0 * COUNT(DISTINCT s.posting_id)
        / MAX(f.n_fam), 1)                    AS pct_role_postings,
  ROUND(AVG(s.age_days), 1)                   AS avg_age_days,
  current_date()                              AS snapshot_date
FROM posting_skills s
JOIN fam f ON s.role_family = f.role_family
WHERE f.n_fam >= 20          -- thin families would be noise
GROUP BY s.role_family, s.skill
HAVING COUNT(DISTINCT s.posting_id) >= 3
ORDER BY s.role_family, n_postings DESC
""")

sbr = spark.table(f"{GOLD}.skill_by_role")

got = {r.role_family for r in
       sbr.select("role_family").distinct().collect()}

print(f"{sbr.count():,} rows across {len(got)} role families")
print(f"families: {sorted(got)}")
display(sbr)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 7b. The brand split
# MAGIC How the brand roles divide. `pct_of_market` is a share of the
# MAGIC postings this tracker collected, not of the whole market: the
# MAGIC brand searches in 01 go deeper than the wider marketing ones.

# COMMAND ----------

spark.sql(f"""
CREATE OR REPLACE TABLE {GOLD}.brand_breakdown AS
WITH brand AS (
  SELECT * FROM postings WHERE role_group = 'brand'
), tot AS (
  SELECT COUNT(*) AS n_brand FROM brand
), allp AS (
  SELECT COUNT(*) AS n_all FROM postings
)
SELECT
  a.role_family,
  COUNT(*)                                AS n_postings,
  ROUND(100.0 * COUNT(*) / MAX(t.n_brand), 1)   AS pct_of_brand,
  ROUND(100.0 * COUNT(*) / MAX(p.n_all), 1)  AS pct_of_market,
  COUNT(DISTINCT a.company)               AS employers,
  ROUND(AVG(a.age_days), 1)               AS avg_age_days,
  percentile_approx(a.age_days, 0.5)      AS median_age_days,
  ROUND(100 * AVG(CASE WHEN a.age_days > 60 THEN 1 ELSE 0 END), 1)
                                          AS pct_over_60d,
  ROUND(100 * AVG(CASE WHEN a.seniority = 'junior' THEN 1 ELSE 0 END), 1)
                                          AS pct_junior,
  ROUND(100 * AVG(CASE WHEN a.language = 'en' THEN 1 ELSE 0 END), 1)
                                          AS pct_english,
  ROUND(100 * AVG(CASE WHEN a.is_agency THEN 1 ELSE 0 END), 1)
                                          AS pct_agency,
  current_date()                          AS snapshot_date
FROM brand a CROSS JOIN tot t CROSS JOIN allp p
GROUP BY a.role_family
ORDER BY n_postings DESC
""")

display(spark.table(f"{GOLD}.brand_breakdown"))

# COMMAND ----------

# MAGIC %md
# MAGIC ### Thin brand families
# MAGIC A family with under 50 postings cannot carry a per-city or
# MAGIC per-seniority claim. This does not stop the run, it prints the
# MAGIC list so you know which figures to treat with care.

# COMMAND ----------

thin = spark.sql(f"""
SELECT role_family, n_postings FROM {GOLD}.brand_breakdown
WHERE n_postings < 50 ORDER BY n_postings
""").collect()

if thin:
    print("thin brand families, do not slice these further:")
    for r in thin:
        print(f"  {r.role_family:16} {r.n_postings:5,}")
else:
    print("every brand family has >= 50 postings")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Which skills each brand family asks for

# COMMAND ----------

spark.sql(f"""
CREATE OR REPLACE TABLE {GOLD}.brand_skill_by_family AS
WITH base AS (
  SELECT s.*, p.role_group
  FROM posting_skills s
  JOIN postings p USING (posting_id)
  WHERE p.role_group = 'brand'
), fam AS (
  SELECT role_family, COUNT(DISTINCT posting_id) AS n_fam
  FROM base GROUP BY role_family
)
SELECT
  b.role_family,
  b.skill,
  MAX(b.skill_category)                       AS skill_category,
  COUNT(DISTINCT b.posting_id)                AS n_postings,
  ROUND(100.0 * COUNT(DISTINCT b.posting_id)
        / MAX(f.n_fam), 1)                    AS pct_of_family,
  current_date()                              AS snapshot_date
FROM base b JOIN fam f USING (role_family)
WHERE f.n_fam >= 20          -- thin families would be noise
GROUP BY b.role_family, b.skill
HAVING COUNT(DISTINCT b.posting_id) >= 3
ORDER BY b.role_family, n_postings DESC
""")

display(spark.table(f"{GOLD}.brand_skill_by_family"))

# COMMAND ----------

# MAGIC %md ## 8. History - what makes the site improve every week

# COMMAND ----------

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {GOLD}.history (
  snapshot_date   DATE,
  metric          STRING,
  dimension       STRING,
  value           DOUBLE
)
""")

today = spark.sql("SELECT current_date()").first()[0]
spark.sql(f"DELETE FROM {GOLD}.history "
          f"WHERE snapshot_date = '{today}'")   # idempotent re-runs

spark.sql(f"""
INSERT INTO {GOLD}.history
SELECT snapshot_date, 'live_postings', 'all',
       CAST(live_postings AS DOUBLE) FROM {GOLD}.market_summary
UNION ALL
SELECT snapshot_date, 'avg_age_days', 'all',
       avg_age_days FROM {GOLD}.market_summary
UNION ALL
SELECT snapshot_date, 'pct_over_60d', 'all',
       pct_over_60d FROM {GOLD}.market_summary
UNION ALL
SELECT snapshot_date, 'skill_pct', skill,
       pct_postings FROM {GOLD}.skill_demand
UNION ALL
SELECT current_date(), 'role_count', role_family,
       CAST(SUM(n_postings) AS DOUBLE)
FROM {GOLD}.role_breakdown GROUP BY role_family
UNION ALL

SELECT current_date(), 'role_avg_age_days', role_family,
       ROUND(AVG(age_days), 1)
FROM postings WHERE role_family <> 'other' GROUP BY role_family
UNION ALL

SELECT current_date(), 'brand_family_pct', role_family, pct_of_brand
FROM {GOLD}.brand_breakdown
UNION ALL
SELECT current_date(), 'brand_share_of_market', 'all',
       CAST(SUM(pct_of_market) AS DOUBLE) FROM {GOLD}.brand_breakdown
""")

display(spark.sql(f"""
SELECT snapshot_date, COUNT(*) AS rows_written
FROM {GOLD}.history GROUP BY snapshot_date ORDER BY 1
"""))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 8b. Postings registry - listings we keep after they expire
# MAGIC

# COMMAND ----------

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {GOLD}.postings_registry (
  posting_id   STRING,
  created_date DATE,
  country      STRING,
  role_group   STRING,
  role_family  STRING,
  seniority    STRING,
  first_seen   DATE
)
""")

spark.sql(f"""
MERGE INTO {GOLD}.postings_registry t
USING (
  SELECT posting_id,
         CAST(created_date AS DATE) AS created_date,
         country, role_group, role_family, seniority,
         current_date() AS first_seen
  FROM postings

  QUALIFY ROW_NUMBER() OVER (
    PARTITION BY posting_id ORDER BY created_date) = 1
) s
ON t.posting_id = s.posting_id
WHEN NOT MATCHED THEN INSERT *
""")

spark.sql(f"""
CREATE OR REPLACE TABLE {GOLD}.new_postings_daily AS
SELECT created_date, country, role_family, seniority,
       COUNT(*) AS n
FROM {GOLD}.postings_registry
WHERE role_family <> 'other'
GROUP BY created_date, country, role_family, seniority
ORDER BY created_date
""")

print(spark.table(f"{GOLD}.postings_registry").count(), "in registry,",
      spark.table(f"{GOLD}.new_postings_daily").count(), "daily rows")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Validation gate
# MAGIC The publish task must not run if any of this fails.

# COMMAND ----------

n = p.count()
assert n > 500, f"only {n} postings, refusing to publish"

# Count each job once on both sides. Quarantine holds every search
# result, with duplicates and unrelated jobs, so compare it with all
# accepted jobs (published and excluded), not just the published ones.
# A job counts as accepted if any copy of it passed. 06 publishes this
# same table.
spark.sql(f"""
CREATE OR REPLACE TABLE {GOLD}.quality_summary AS
WITH accepted AS (
  SELECT posting_id FROM {SILVER}.postings
  UNION
  SELECT posting_id FROM {SILVER}.excluded
),
rejected AS (
  SELECT posting_id FROM {SILVER}.quarantine
  EXCEPT
  SELECT posting_id FROM accepted
),
counts AS (
  SELECT (SELECT COUNT(*) FROM accepted) AS accepted_jobs,
         (SELECT COUNT(*) FROM rejected) AS rejected_jobs
)
SELECT accepted_jobs, rejected_jobs,
       CAST(rejected_jobs AS DOUBLE)
         / (accepted_jobs + rejected_jobs) AS rejected_rate
FROM counts
""")

quality = spark.table(f"{GOLD}.quality_summary").first()
q, q_rate = quality.rejected_jobs, quality.rejected_rate
print(f"quality: {quality.accepted_jobs:,} jobs accepted, "
      f"{q:,} rejected ({q_rate:.1%})")
assert q_rate < 0.10, f"quarantine rate {q_rate:.1%} too high"


age_max = p.agg(F.max("age_days")).first()[0]
assert age_max <= 365, (
    f"oldest posting is {age_max} days. 03_silver_clean caps this at "
    f"365; re-run it before publishing.")

print(f"validation passed: {n:,} postings, {q:,} rejected, "
      f"oldest {age_max} d")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 9. The public postings table
# MAGIC Everything above is an aggregate. This is the one table that ships
# MAGIC individual rows, so the reader can click from a bar to the jobs
# MAGIC behind it instead of taking the bar on trust.
# MAGIC
# MAGIC

# COMMAND ----------

# The site's skill filter reads `skills` from each posting. LEFT JOIN,
# so a posting that names no skill is still published.
spark.sql(f"""
CREATE OR REPLACE TABLE {GOLD}.postings_public AS
WITH sk AS (
  SELECT posting_id, sort_array(collect_set(skill)) AS skills
  FROM posting_skills GROUP BY posting_id
)
SELECT
  p.posting_id,
  p.title_raw       AS title,
  p.company,
  p.city,
  p.country,
  p.role_group,
  p.role_family,
  p.seniority,
  p.language,
  p.is_agency,
  p.age_days,
  p.created_date,
  p.redirect_url    AS url,
  sk.skills,
  current_date()    AS snapshot_date
FROM postings p LEFT JOIN sk ON p.posting_id = sk.posting_id
WHERE p.redirect_url IS NOT NULL
  AND length(p.redirect_url) > 0
ORDER BY p.created_date DESC
""")

pub = spark.table(f"{GOLD}.postings_public")
n_pub = pub.count()

print(f"public postings : {n_pub:,} of {n:,} "
      f"({n_pub/max(n,1):.1%} linkable)")

# The site's family filter is built from this column, so a family that
# exists in role_breakdown but not here would render an empty dropdown
# entry. Compare the two.
fams_agg = {r.role_family for r in
            spark.table(f"{GOLD}.role_breakdown").select(
                "role_family").distinct().collect()}
fams_pub = {r.role_family for r in
            pub.select("role_family").distinct().collect()}

missing = fams_agg - fams_pub
if missing:
    print(f"  <-- families with no linkable postings: "
          f"{sorted(missing)}")

assert n_pub > 500, f"only {n_pub} linkable postings, refusing to ship"

groups = {r.role_group for r in
          pub.select("role_group").distinct().collect()}
assert groups <= {"brand", "marketing"}, \
    f"unexpected role groups in the public postings: {sorted(groups)}"

display(pub.groupBy("role_family").count().orderBy(F.desc("count")))

# COMMAND ----------

# MAGIC %sql
# MAGIC -- 1. add country to city_breakdown
# MAGIC CREATE OR REPLACE TABLE jobs.marketing_gold.city_breakdown AS
# MAGIC SELECT country, city,
# MAGIC        COUNT(*) AS n_postings,
# MAGIC        ROUND(AVG(age_days), 1) AS avg_age_days,
# MAGIC        ROUND(100 * AVG(CASE WHEN language='en' THEN 1 ELSE 0 END), 1)
# MAGIC          AS pct_english,
# MAGIC        ROUND(100 * AVG(CASE WHEN is_agency THEN 1 ELSE 0 END), 1)
# MAGIC          AS pct_agency
# MAGIC FROM postings
# MAGIC GROUP BY country, city
# MAGIC ORDER BY n_postings DESC;
# MAGIC
# MAGIC
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC -- 2. add country and role_group to role_breakdown
# MAGIC --    role_group is 'brand' or 'marketing', so a chart can roll
# MAGIC --    the brand families back up to one bar without anyone
# MAGIC --    hardcoding their names again.
# MAGIC CREATE OR REPLACE TABLE jobs.marketing_gold.role_breakdown AS
# MAGIC SELECT country, role_group, role_family, seniority,
# MAGIC        COUNT(*) AS n_postings,
# MAGIC        ROUND(AVG(age_days), 1) AS avg_age_days,
# MAGIC        percentile_approx(age_days, 0.5) AS median_age_days,
# MAGIC        ROUND(100*AVG(CASE WHEN age_days>7  THEN 1 ELSE 0 END),1)
# MAGIC          AS pct_over_7d,
# MAGIC        ROUND(100*AVG(CASE WHEN age_days>30 THEN 1 ELSE 0 END),1)
# MAGIC          AS pct_over_30d,
# MAGIC        ROUND(100*AVG(CASE WHEN age_days>60 THEN 1 ELSE 0 END),1)
# MAGIC          AS pct_over_60d,
# MAGIC        ROUND(100*AVG(CASE WHEN age_days>90 THEN 1 ELSE 0 END),1)
# MAGIC          AS pct_over_90d,
# MAGIC        ROUND(100 * AVG(CASE WHEN language='en' THEN 1 ELSE 0 END), 1)
# MAGIC          AS pct_english
# MAGIC FROM postings
# MAGIC GROUP BY country, role_group, role_family, seniority
# MAGIC ORDER BY n_postings DESC;
# MAGIC
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC
# MAGIC CREATE OR REPLACE TABLE jobs.marketing_gold.country_breakdown AS
# MAGIC SELECT
# MAGIC   country,
# MAGIC   COUNT(*)                                    AS n_postings,
# MAGIC   COUNT(DISTINCT company)                     AS employers,
# MAGIC   ROUND(AVG(age_days), 1)                     AS avg_age_days,
# MAGIC   percentile_approx(age_days, 0.5)            AS median_age_days,
# MAGIC   ROUND(100*AVG(CASE WHEN age_days>30 THEN 1 ELSE 0 END),1)
# MAGIC     AS pct_over_30d,
# MAGIC   ROUND(100*AVG(CASE WHEN age_days>60 THEN 1 ELSE 0 END),1)
# MAGIC     AS pct_over_60d,
# MAGIC   ROUND(100*AVG(CASE WHEN age_days>90 THEN 1 ELSE 0 END),1)
# MAGIC     AS pct_over_90d,
# MAGIC   ROUND(100*AVG(CASE WHEN language='en' THEN 1 ELSE 0 END),1)
# MAGIC     AS pct_english,
# MAGIC   ROUND(100*AVG(CASE WHEN salary_min IS NOT NULL THEN 1 ELSE 0 END),1)
# MAGIC     AS pct_with_salary,
# MAGIC   ROUND(100*AVG(CASE WHEN is_agency THEN 1 ELSE 0 END),1)
# MAGIC     AS pct_agency
# MAGIC FROM jobs.marketing_silver.postings
# MAGIC GROUP BY country
# MAGIC ORDER BY n_postings DESC;
# MAGIC
# MAGIC SELECT * FROM jobs.marketing_gold.country_breakdown;