# Databricks notebook source
# MAGIC %md
# MAGIC # 03 - Silver: parse, classify, deduplicate, validate
# MAGIC

# COMMAND ----------

CAT      = "jobs"
BRONZE   = f"{CAT}.marketing_bronze"
SILVER   = f"{CAT}.marketing_silver"

from pyspark.sql import functions as F, Window
import datetime

SNAPSHOT = datetime.date.today().isoformat()

# COMMAND ----------

# MAGIC %md ## Load the latest snapshot only
# MAGIC Bronze appends every weekly run. Silver must represent
# MAGIC "what was live at the most recent pull", not a growing archive.

# COMMAND ----------

b = spark.table(f"{BRONZE}.postings_flat")

latest = b.agg(F.max("pull_date")).first()[0]
b = b.filter(F.col("pull_date") == latest)
print(f"using snapshot {latest}: {b.count():,} rows")

# COMMAND ----------

# MAGIC %md ## Helpers

# COMMAND ----------

def col_or_null(df, name, cast="string"):
    if name in df.columns:
        return F.col(name).cast(cast)
    return F.lit(None).cast(cast)


def fold(c):
    c = F.lower(F.trim(c))
    for a, b_ in [("ä", "ae"), ("ö", "oe"),
                  ("ü", "ue"), ("ß", "ss")]:
        c = F.regexp_replace(c, a, b_)
    return c

#Agency keywords
AGENCY_RX = (r"(consulting|personal|recruit|staffing|hays|"
             r"randstad|michael page|robert half|experis|"
             r"gulp|solcom|amoria|darwin|huzzle|talent)")

a2 = F.expr("try_element_at(location.area, 2)")
a3 = F.expr("try_element_at(location.area, 3)")

# COMMAND ----------

# MAGIC %md ## Classification patterns
# MAGIC Matched against folded titles: lower case, with ae/oe/ue/ss for
# MAGIC umlauts. Python and Spark (Java) both run these strings, so use
# MAGIC only syntax that both support.

# COMMAND ----------

INVALID = (r"initiativbewerbung|talentpool|"
           r"^deine aufgaben|^\"+title|^zum \d|^wachstum durch")

# "intern" alone is also German for "internal", so it only counts at
# the start of a title or directly before a bracket.
ENTRY = (r"\bausbildung\b|\bazubi|duales? studium|dualer bachelor|"
         r"\bwerkstudent|werkstudierend|working student|"
         r"\bpraktikum\b|\bpraktikant|\binternship\b|^intern\b|"
         r"\bintern\s*\(|\bvolontariat|\bvolontaer|"
         r"\btrainee\b|traineeprogramm|bachelor thesis|"
         r"master student|studienkolleg|bachelor of science|"
         r"\bdhbw\b|\bhwr\b|b\.\s?a\.\s+in\b|"
         r"^b\.\s?a\.|abschlussarbeit")

# "Brand" is also the German word for fire.
FIRE = (r"brandschutz|brandmelde|brandbekaempf|brandsicher|"
        r"brandverhuet|brandursach|brandinspekt|brandmeister|"
        r"feuerwehr|vorbeugender brand|"
        r"\bbrand\W+(?:(?:und|u\.|&)\W*)?"
        r"(?:explosion|katastroph|einbruch|rauch|arbeitsschutz|"
        r"waerme|gefahren|sicherheit|wasserschad)")

LEGAL = (r"markenrecht|markenanw|markenschutz|trademark|\bip counsel|"
         r"brand protection|patentanw|rechtsanw")

# Selling or promoting in person, not marketing.
PROMOTION = (r"brand ambassador|markenbotschaft|\bpromoter|"
             r"promotion(?:s)?(?:mitarbeit|kraft|job)|"
             r"verkaeufer|verkaufsberat|"
             r"sales (?:associate|assistant|advisor)|"
             r"store manager|filialleit|"
             r"telemarketing|call[\s\-]?center|network marketing")

FINANCE = r"controlling|\bcontroller\b|buchhalt"

TECHNICAL = (r"software[\s\-]?(?:engineer|developer|entwickl|architekt)|"
             r"(?<!business )\bdeveloper\b|\bentwickler|webentwickl|"
             r"\bengineer\b|"
             r"data (?:scientist|analyst)|datenanalyst|"
             r"marketing cloud[\s\-]*(?:consult|architect|admin)")

# Only named design jobs: a bare "designer" would also drop
# "Brand Manager Designer Fashion".
DESIGN = (r"(?:graphic|grafik|brand|web|ux|ui|motion|"
          r"communications?|kommunikations|corporate|visual)"
          r"[\s\-/]*design(?:er)?\b|"
          r"\bgrafiker|mediengestalt|art[\s\-]?director")

# Employer branding is HR work, so it must be tested before any brand
# rule: "Employer Brand Manager" is not a consumer brand job.
R_EMPLOYER = (r"employer[\s\-]*brand|arbeitgebermarke|"
              r"personalmarketing|hochschulmarketing|"
              r"\b(?:hr|recruiting|recruitment|talent)[\s\-]*marketing")

# Building blocks for the brand rules.
#   _B  the word "brand", but not "multi-brand" (a retail format)
#   _J  what may join two words: spaces, "&", "/", "und", "and"...
_B = r"(?<!multi[\s\-])\bbrand(?:s|ing)?\b"
_J = r"[\s\-/&+,()|:]*(?:(?:and|und|et)\b)?[\s\-/&+,()|:]*"

R_BRAND_COMMS = (
    _B + _J + r"(?:communication|kommunikation|content|campaign|"
              r"kampagne|storytell|pr\b)|"
    r"(?:communications?|kommunikation)" + _J + _B + r"|"
    r"markenkommunikation|\bmarken?\b" + _J + r"kommunikation|"
    r"kommunikation" + _J + r"\bmarken?\b")

R_BRAND_MARKETING = (
    _B + _J + r"marketing|marketing\w*\b.{0,30}" + _B + r"|"
    + _B + _J + r"(?:activation|aktivierung|experience|engagement|"
                r"partnership|kooperation)|"
    r"\bbrandmarketing|markenmarketing|markenaktivierung|markenerlebnis|"
    r"\bmarken?\b" + _J + r"marketing|"
    r"marketing" + _J + r"\bmarken?\b")

R_BRAND_STRATEGY = (
    _B + _J + r"(?:strateg|planner|planning|consult|berat|"
              r"positioning|positionierung|insight|development)|"
    r"\bstrateg\w*" + _J + _B + r"|"
    r"markenstrateg|markenberat|markenentwickl|markenpositionier")

# The second half covers "Head of Brand" and "Manager Brand". It skips
# sales titles, so "Area Sales Manager Brand X" is not a brand job.
R_BRAND_MGMT = (
    _B + _J + r"(?:(?:product|produkt|portfolio|category|equity|"
              r"project|projekt|operations|growth|creative|"
              r"digital|global|senior|junior)" + _J + r")?"
    r"(?:manag|lead\b|director|direktor|head\b|owner|specialist|"
    r"spezialist|coordinator|koordinator|executive|referent|"
    r"expert|officer|assistant|assistenz|leit)|"
    r"^(?!.*(?:\bsales\b|vertrieb|account manager)).*"
    r"\b(?:head|director|direktor|leit\w*|manager\w*|vp|referent\w*|"
    r"lead)\b(?:[\s\-,/|:(]+(?:of|for|fuer|the|global|der|die))*"
    r"[\s\-,/|:(]+(?:" + _B + r"|marke\b)|"
    r"\bbrandmanag|markenmanag|markenfuehr|markenverantwort|markenleit|"
    r"markenreferent|"
    r"\bchef(?:fe)? de marque|"
    r"responsable\s+(?:de\s+)?(?:la\s+)?marque")

R_PRODUCT = r"product[\s\-]*marketing|produktmarketing"
R_TRADE = (r"(?:trade|shopper|retail|channel|pos|category)"
           r"[\s\-]*marketing|handelsmarketing|verkaufsfoerderung")
R_PERFORMANCE = (r"performance[\s\-]*market|growth[\s\-]*market|"
                 r"paid[\s\-]*(?:media|social|search|ads)|"
                 r"\bsea\b|\bppc\b|google ads|programmatic|affiliate|"
                 r"media[\s\-]*(?:buyer|planner)|mediaplan")
R_SOCIAL = (r"social[\s\-]*media|community[\s\-]*manag|influencer|"
            r"creator[\s\-]*(?:manag|partner|market)|tiktok")
R_CONTENT = (r"content[\s\-]*(?:market|manag|creat|strateg|"
             r"specialist|spezialist|lead|editor)|"
             r"\bseo\b|copywriter|\btexter|werbetexter|online-?redakt")
R_CRM = (r"\bcrm[\s\-]*(?:market|manag|campaign|kampagn|specialist|"
         r"spezialist|lead)|"
         r"(?:e[\s\-]?mail|newsletter|lifecycle|retention|loyalty)"
         r"[\s\-]*(?:market|manag)|marketing[\s\-]*automation")
R_EVENT = (r"(?:event|messe|live)[\s\-]*marketing|"
           r"marketing\w*\b.{0,20}\bevents?\b|"
           r"\bevents?\b.{0,20}marketing")
R_DIGITAL = (r"(?:digital|online|e[\s\-]?commerce|internet)"
             r"[\s\-]*marketing")
# Any other marketing title. Tested before communications, so
# "Marketing & Communications Manager" counts as marketing.
R_MARKETING = (r"marketing|\bcmo\b|werbeleit|kampagnenmanag|"
               r"campaign manager")
R_COMMS = (r"unternehmenskommunikation|corporate communication|"
           r"public relations|pressesprech|pressereferent|"
           r"\bpr[\s\-]*(?:manag|referent|berat|consult|specialist|"
           r"lead)|"
           r"(?<!unified )\bcommunications?[\s\-]*(?:manager|"
           r"specialist|lead\b|officer|director|consultant|expert)|"
           r"kommunikations(?:manag|referent|leit|berat|spezialist)|"
           r"\b(?:referent\w*|manager\w*|leit\w*|head)\W+"
           r"(?:of\s+|fuer\s+)?"
           r"(?:(?:interne|externe)[\s/&]+(?:und\s+)?)*"
           r"(?:kommunikation|communications?)\b")

# The order is the classifier: the first matching rule wins. The Spark
# column below is built from this list, so there is nothing to mirror.
ORDER = [
    # removed
    ("invalid", INVALID), ("entry programme", ENTRY),
    ("fire safety", FIRE), ("trademark / legal", LEGAL),
    ("sales / promotion", PROMOTION), ("finance", FINANCE),
    ("technical / data", TECHNICAL), ("design", DESIGN),
    # HR, so ahead of the brand rules
    ("employer branding", R_EMPLOYER),
    # brand
    ("brand communications", R_BRAND_COMMS),
    ("brand marketing", R_BRAND_MARKETING),
    ("brand strategy", R_BRAND_STRATEGY),
    ("brand management", R_BRAND_MGMT),
    # wider marketing, most specific first
    ("product marketing", R_PRODUCT),
    ("trade marketing", R_TRADE),
    ("performance marketing", R_PERFORMANCE),
    ("social media", R_SOCIAL),
    ("content / seo", R_CONTENT),
    ("crm / email", R_CRM),
    ("event marketing", R_EVENT),
    ("digital marketing", R_DIGITAL),
    ("marketing management", R_MARKETING),
    ("communications / pr", R_COMMS),
]

# Order here is the order the site should show them in.
BRAND_FAMILIES = ["brand management", "brand marketing",
                  "brand strategy", "brand communications"]

MARKETING_FAMILIES = ["marketing management", "product marketing",
                      "trade marketing", "performance marketing",
                      "digital marketing", "content / seo",
                      "social media", "crm / email",
                      "communications / pr", "event marketing",
                      "employer branding"]

KEEP = BRAND_FAMILIES + MARKETING_FAMILIES

# COMMAND ----------

# MAGIC %md
# MAGIC ## Classifier tests
# MAGIC Ordering bugs are silent: a title still lands somewhere, just in
# MAGIC the wrong family. These run before anything is written.
# MAGIC `tests/test_classifier.py` runs this same cell in CI.

# COMMAND ----------

import re as _re


def _fold(s):
    s = s.lower().strip()
    for a, b_ in [("ä", "ae"), ("ö", "oe"), ("ü", "ue"), ("ß", "ss")]:
        s = s.replace(a, b_)
    return s


def classify(title):
    n = _fold(title)
    for fam, rx in ORDER:
        if _re.search(rx, n):
            return fam
    return "other"


CASES = [
    # brand
    ("Brand Manager (m/w/d)",                    "brand management"),
    ("Junior Brand Manager:in FMCG",             "brand management"),
    ("Senior Brand & Product Manager",           "brand management"),
    ("Brand Manager Designer Fashion",           "brand management"),
    ("Brandmanager (m/w/d)",                     "brand management"),
    ("Brand Growth Manager",                     "brand management"),
    ("Head of Brand",                            "brand management"),
    ("Director, Global Brand",                   "brand management"),
    ("Markenmanager*in",                         "brand management"),
    ("Leiter Markenführung",                     "brand management"),
    ("Referent Marke (m/w/d)",                   "brand management"),
    ("Cheffe de marque",                         "brand management"),
    ("Brand Marketing Manager",                  "brand marketing"),
    ("Brand & Marketing Manager",                "brand marketing"),
    ("Marketing Manager Brand (m/w/d)",          "brand marketing"),
    ("Referent Marketing und Marke",             "brand marketing"),
    ("Brandmarketing Manager",                   "brand marketing"),
    ("Brand Activation Manager",                 "brand marketing"),
    ("Brand Strategist",                         "brand strategy"),
    ("Markenstratege (m/w/d)",                   "brand strategy"),
    ("Consultant Strategy & Brand",              "brand strategy"),
    ("Brand Communications Manager",             "brand communications"),
    ("Manager Marke und Kommunikation",          "brand communications"),
    ("Referent Markenkommunikation",             "brand communications"),
    # employer branding is HR, not brand
    ("Employer Branding Manager",                "employer branding"),
    ("Employer Brand Manager (m/w/d)",           "employer branding"),
    ("Spezialist Personalmarketing",             "employer branding"),
    # wider marketing
    ("Product Marketing Manager",                "product marketing"),
    ("Trade Marketing Manager",                  "trade marketing"),
    ("Shopper-Marketing Manager",                "trade marketing"),
    ("Performance Marketing Manager",            "performance marketing"),
    ("SEO/SEA Manager",                          "performance marketing"),
    ("Social Media Manager (m/w/d)",             "social media"),
    ("Content Marketing Manager",                "content / seo"),
    ("CRM Manager",                              "crm / email"),
    ("E-Mail-Marketing Manager",                 "crm / email"),
    ("Event Marketing Manager",                  "event marketing"),
    ("Online Marketing Manager",                 "digital marketing"),
    ("Marketingleiter (m/w/d)",                  "marketing management"),
    ("Sales & Marketing Manager",                "marketing management"),
    ("Kaufmännischer Mitarbeiter Marketing",     "marketing management"),
    ("Marketing & Communications Manager",       "marketing management"),
    ("Marketing Manager Multi-Brand Retail",     "marketing management"),
    ("Marketing Manager Software",               "marketing management"),
    ("Referent Unternehmenskommunikation",       "communications / pr"),
    ("Referent interne Kommunikation",           "communications / pr"),
    ("Leiter interne/externe Kommunikation",     "communications / pr"),
    ("PR Manager",                               "communications / pr"),
    # "Brand" meaning fire
    ("Brandschutzbeauftragter (m/w/d)",          "fire safety"),
    ("Projektleiter Brandmeldetechnik",          "fire safety"),
    ("Fachplaner Brand- und Explosionsschutz",   "fire safety"),
    ("Manager Brand- und Katastrophenschutz",    "fire safety"),
    ("Techniker Brand-/Einbruchmeldetechnik",    "fire safety"),
    # other exclusions
    ("Werkstudent Brand Marketing",              "entry programme"),
    ("Marketing Intern (m/f/d)",                 "entry programme"),
    ("Brand Management Internship",              "entry programme"),
    ("Brand Ambassador",                         "sales / promotion"),
    ("Brand Store Manager",                      "sales / promotion"),
    ("Mitarbeiter Telemarketing",                "sales / promotion"),
    ("Brand Protection Manager",                 "trademark / legal"),
    ("Rechtsanwalt Markenrecht",                 "trademark / legal"),
    ("Marketing Controller",                     "finance"),
    ("Data Analyst Marketing",                   "technical / data"),
    ("Brand Designer",                           "design"),
    ("Area Sales Manager Brand Retail",          "other"),
    ("Brand Sales Manager",                      "other"),
    ("Manager Unified Communications",           "other"),
    ("Telecommunications Manager",               "other"),
    # the old tracker's main role must stay out
    ("Data Engineer",                            "technical / data"),
]

fails = [(t, classify(t), e) for t, e in CASES if classify(t) != e]
for t, got, exp in fails:
    print(f"FAIL  {t!r} -> {got}, expected {exp}")
print(f"{len(CASES) - len(fails)}/{len(CASES)} classifier tests passed")
assert not fails, "classifier is wrong, fix it before writing"

# COMMAND ----------

# MAGIC %md ## Parse and classify

# COMMAND ----------

# One F.when() per rule, in ORDER, so Spark and classify() cannot drift.
role_family = None
for _fam, _rx in ORDER:
    _hit = F.col("title_norm").rlike(_rx)
    role_family = (F.when(_hit, _fam) if role_family is None
                   else role_family.when(_hit, _fam))
role_family = role_family.otherwise("other")

CITY_STATES = ["berlin", "hamburg", "bremen", "wien",
               "basel-stadt", "genf", "geneve", "geneva"]

a2 = F.expr("try_element_at(location.area, 2)")
a3 = F.expr("try_element_at(location.area, 3)")

s = (b
    .withColumn("title_raw", F.trim(F.col("title")))
    .withColumn("title_norm", fold(F.col("title")))
    .withColumn("description",
                F.coalesce(F.col("description"), F.lit("")))
    .withColumn("desc_chars", F.length("description"))
    .withColumn("desc_truncated",
                F.col("description").endswith("…"))


    .withColumn("company", F.trim(F.col("company.display_name")))
    .withColumn("company_norm", fold(F.col("company")))
    .withColumn("is_agency",
                F.col("company_norm").rlike(AGENCY_RX))

    .withColumn("city_raw", F.col("location.display_name"))
    .withColumn("region", F.coalesce(fold(a2), F.lit("unknown")))
  

    .withColumn("city",
        F.when(fold(a2).isin(*CITY_STATES), fold(a2))
         .when(a3.isNotNull(), fold(a3))
         .otherwise(F.coalesce(fold(a2), F.lit("unknown"))))
    # "muenchen (kreis)" -> "muenchen"
    .withColumn("city",
        F.trim(F.regexp_replace(F.col("city"),
                                r"\s*\(.*?\)\s*$", "")))
    # "graz-umgebung" -> "graz", "linz-land" -> "linz"
    .withColumn("city",
        F.regexp_replace(F.col("city"),
                         r"[-\s](umgebung|umland|land|stadt)$", ""))
    # "region hannover" -> "hannover"
    .withColumn("city",
        F.regexp_replace(F.col("city"),
                         r"^(region|regionalverband)\s+", ""))
    # "freiburg im breisgau" -> "freiburg"
    # "bern-mittelland" -> "bern"
    .withColumn("city",
        F.regexp_replace(F.col("city"),
                         r"(\s+im\s+breisgau|-mittelland)$", ""))
    .withColumn("city",
        F.regexp_replace(F.col("city"), " am main$", ""))
    .withColumn("city", F.trim(F.col("city")))

    .withColumn("category", F.col("category.label"))

   
    .withColumn("redirect_url", col_or_null(b, "redirect_url"))

    .withColumn("salary_min", col_or_null(b, "salary_min", "double"))
    .withColumn("salary_max", col_or_null(b, "salary_max", "double"))
    # Adzuna salaries should be yearly, but some look hourly, monthly or
    # simply wrong. Clear both values and keep the job: a bad salary
    # says nothing about the job itself. Bronze keeps the originals.
    .withColumn("salary_cleared", F.coalesce(
        ~F.col("salary_min").between(12000, 400000), F.lit(False)))
    .withColumn("salary_min",
                F.when(~F.col("salary_cleared"), F.col("salary_min")))
    .withColumn("salary_max",
                F.when(~F.col("salary_cleared"), F.col("salary_max")))
    .withColumn("salary_is_predicted",
                col_or_null(b, "salary_is_predicted") == "1")
    .withColumn("contract_type", col_or_null(b, "contract_type"))
    .withColumn("contract_time", col_or_null(b, "contract_time"))
    .withColumn("currency",
        F.when(F.col("country") == "ch", "CHF").otherwise("EUR"))

    .withColumn("created_ts", F.to_timestamp("created"))
    .withColumn("created_date", F.to_date("created_ts"))
    .withColumn("snapshot_date", F.lit(SNAPSHOT).cast("date"))
    .withColumn("age_days",
                F.datediff(F.col("snapshot_date"),
                           F.col("created_date")))

   
    .withColumn("seniority",
        F.when(F.col("title_norm").rlike(
            r"\b(senior|sr\.?|lead|principal|head|director|"
            r"staff|chief|vp|cmo|leiter|leiterin|leitung)\b|"
            r"(marketing|kommunikations|marken|bereichs|abteilungs|"
            r"team)leit"), "senior")
         .when(F.col("title_norm").rlike(
            r"\b(junior|jr\.?|entry|graduate|absolvent|"
            r"einsteiger|associate)\b"), "junior")
         .otherwise("mid"))

    # Rules and their order: see ORDER above.
    .withColumn("role_family", role_family)

    # Coarse grouping, so a chart can show "all brand" in one bar
    # without hardcoding the family names again.
    .withColumn("role_group",
        F.when(F.col("role_family").isin(*BRAND_FAMILIES), "brand")
         .when(F.col("role_family").isin(*MARKETING_FAMILIES),
               "marketing")
         .otherwise("excluded"))

    .withColumn("gendered_tag",
        F.col("title_norm").rlike(
            r"\(?\s*[mwdfxa](\s*/\s*[mwdfxa]){1,3}"))

    .withColumn("language",
        F.when(F.col("description").rlike(
            r"\b(und|der|die|das|mit|für|Kenntnisse|Erfahrung|"
            r"Wir suchen|Deine|Ihre)\b"), "de")
         .otherwise("en"))

    .withColumn("posting_id", F.sha2(F.concat_ws("|",
        F.lower(F.trim("title_raw")),
        F.lower(F.coalesce(F.col("company"), F.lit(""))),
        F.col("city"),
        F.substring(F.lower("description"), 1, 200)), 256))

    .withColumnRenamed("id", "adzuna_id")
)

# COMMAND ----------

# MAGIC %md ## Duplicates
# MAGIC

# COMMAND ----------

total  = s.count()
by_id  = s.select("adzuna_id").distinct().count()
unique = s.select("posting_id").distinct().count()

print(f"raw posting rows      : {total:,}")
print(f"unique adzuna_id      : {by_id:,}")
print(f"unique after hashing  : {unique:,}")
print(f"query overlap         : {1 - by_id/total:.1%}  "
      f"(artefact of overlapping searches, do not publish)")
print(f"genuine repost rate   : {(by_id - unique)/by_id:.1%}  "
      f"(same job relisted under a new id)")

# COMMAND ----------

# MAGIC %md ## Quality rules

# COMMAND ----------

RULES = {
    "title_present":
        "title_raw IS NOT NULL AND length(title_raw) > 3",
    "not_invalid":
        "role_family <> 'invalid'",
    "company_present":
        "company IS NOT NULL AND length(company) > 1",
    "city_present":
        "city IS NOT NULL",
    "date_plausible":
        "created_date IS NOT NULL "
        "AND created_date >= '2024-01-01' "
        "AND created_date <= current_date()",
    "age_non_negative":
        "age_days >= 0",
    "salary_ordered":
        "salary_max IS NULL OR salary_min IS NULL "
        "OR salary_max >= salary_min",
}

n_cleared = s.filter("salary_cleared").count()
print(f"implausible salary cleared, job kept for the other checks: "
      f"{n_cleared:,} search results")

for name, rule in RULES.items():
    n = s.filter(f"NOT ({rule})").count()
    flag = "   <-- check" if n > total * 0.05 else ""
    print(f"{name:18} failed: {n:6,}{flag}")

# COMMAND ----------

cond = " AND ".join(f"({r})" for r in RULES.values())


w = Window.partitionBy("posting_id").orderBy(F.asc("created_ts"))

passed = (s.filter(cond)
           .withColumn("rn", F.row_number().over(w))
           .filter("rn = 1").drop("rn"))

quarantine = s.filter(f"NOT ({cond})")

print(f"passed quality  : {passed.count():,}")
print(f"quarantined     : {quarantine.count():,}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Scope filter
# MAGIC Everything that is not a marketing role is removed here, and
# MAGIC written to `silver.excluded` so the decision can be audited.

# COMMAND ----------

MAX_AGE_DAYS = 365

in_scope = passed.filter(F.col("role_family").isin(KEEP))

clean = in_scope.filter(F.col("age_days") <= MAX_AGE_DAYS)
stale = in_scope.filter(F.col("age_days") >  MAX_AGE_DAYS)

# Both go to silver.excluded, tagged, so either decision can be
# audited or reversed without re-running the ingest.
off_scope = (passed.filter(~F.col("role_family").isin(KEEP))
                   .withColumn("exclude_reason", F.lit("out of scope")))
excluded  = off_scope.unionByName(
    stale.withColumn("exclude_reason",
                     F.lit(f"older than {MAX_AGE_DAYS} days")))

n_keep  = clean.count()
n_stale = stale.count()
n_drop  = off_scope.count()
n_all   = n_keep + n_stale + n_drop

print(f"kept        : {n_keep:,} live marketing roles")
print(f"out of scope: {n_drop:,} ({n_drop / n_all:.1%})")
print(f"stale >{MAX_AGE_DAYS}d : {n_stale:,} ({n_stale / n_all:.1%})")
print()

before = in_scope.agg(F.avg("age_days")).first()[0]
after  = clean.agg(F.avg("age_days")).first()[0]
print(f"mean age before cut : {before:.1f} d")
print(f"mean age after cut  : {after:.1f} d  "
      f"({after - before:+.1f})")
print()

display(excluded.groupBy("exclude_reason", "role_family").count()
                .orderBy(F.desc("count")))

# COMMAND ----------

# MAGIC %md
# MAGIC ### Brand coverage, and what the rules left out
# MAGIC Read the second table after every rule change. It lists titles
# MAGIC that mention a brand or marketing but were not published. If a
# MAGIC real job shows up, add it to `CASES` and fix the rule.

# COMMAND ----------

n_brand = clean.filter(F.col("role_group") == "brand").count()
print(f"brand roles : {n_brand:,} of {n_keep:,} "
      f"({n_brand / max(n_keep, 1):.1%})")

display(clean.groupBy("role_group", "role_family").count()
             .orderBy("role_group", F.desc("count")))

near_miss = off_scope.filter(
    F.col("title_norm").rlike(r"brand|\bmarken?|marketing")
    & ~F.col("role_family").isin("fire safety", "entry programme"))

print(f"brand or marketing titles left out: {near_miss.count():,}")
display(near_miss.select("role_family", "title_raw", "company")
                 .orderBy("role_family", "title_raw").limit(200))

# COMMAND ----------

# MAGIC %md
# MAGIC ### Link coverage
# MAGIC The public postings table is only useful if a row can be clicked
# MAGIC through. A row without `redirect_url` is a dead entry, so measure
# MAGIC it here rather than discovering it as a broken link on the site.

# COMMAND ----------

linkable = clean.filter(
    F.col("redirect_url").isNotNull()
    & (F.length("redirect_url") > 0)).count()

print(f"rows with a redirect_url : {linkable:,} / {n_keep:,} "
      f"({linkable/max(n_keep,1):.1%})")
if linkable < n_keep * 0.95:
    print("  <-- the aggregator changed its payload. Check that "
          "bronze still explodes redirect_url before publishing.")

# COMMAND ----------

COLS = ["posting_id", "adzuna_id", "country", "title_raw",
        "title_norm", "role_family", "role_group",
        "seniority", "gendered_tag",
        "company", "company_norm", "is_agency",
        "city", "city_raw", "region", "category", "language",
        "redirect_url",
        "description", "desc_chars", "desc_truncated",
        "salary_min", "salary_max", "salary_is_predicted",
        "contract_type", "contract_time",
        "created_date", "age_days", "snapshot_date",
        "query_role", "ingest_ts"]

(clean.select(*COLS).write.mode("overwrite")
      .option("overwriteSchema", "true")
      .saveAsTable(f"{SILVER}.postings"))

# excluded carries the extra reason column so the two cuts stay
# separable: role scope and staleness are different decisions.
(excluded.select(*COLS, "exclude_reason").write.mode("overwrite")
         .option("overwriteSchema", "true")
         .saveAsTable(f"{SILVER}.excluded"))

(quarantine.write.mode("overwrite")
           .option("overwriteSchema", "true")
           .saveAsTable(f"{SILVER}.quarantine"))