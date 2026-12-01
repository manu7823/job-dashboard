# Brand and marketing jobs in Germany, Austria and Switzerland

[![tests](https://github.com/manu7823/job-dashboard/actions/workflows/tests.yml/badge.svg)](https://github.com/manu7823/job-dashboard/actions/workflows/tests.yml)

A job tracker for the DACH marketing market, **focused on brand marketing**. A Databricks pipeline searches the Adzuna API, removes duplicates, sorts jobs by title and publishes the results to a static dashboard. The job list opens on brand roles, and wider marketing roles are one filter away.

`docs/data/` has no job data until the pipeline's first full run is published.

## What is included

| Group | Roles |
|---|---|
| **Brand** | Brand management, brand marketing, brand strategy, brand communications |
| **Marketing** | General marketing, product, trade, performance, digital, content/SEO, social media, CRM/email, communications/PR, events, employer branding |

Employer branding is not counted as a brand role because it is usually HR work.

**Left out:**

- Entry programmes (Ausbildung, Werkstudent, Praktikum, Volontariat, Trainee)
- Brand ambassador, promotion and shop jobs
- Design, trademark law, controlling and technical roles
- Fire safety jobs: "Brand" is also German for fire, so a search can return *Brandschutz* jobs

Excluded jobs are saved in `jobs.marketing_silver.excluded`. Notebook 03 also lists excluded titles that mention a brand or marketing, so you can spot jobs that were wrongly left out.

## How it works

```
Adzuna API        de, at, ch: 6 brand and 10 wider marketing searches
    |
01  raw JSON      jobs.marketing_bronze.raw (volume)
02  bronze        Auto Loader, append-only raw responses
03  silver        classify, filter, deduplicate, check quality
04  skills        match titles and descriptions to a skills list
05  gold          totals, history and the public job list
06  publish       commit docs/data/*.json to GitHub
    |
GitHub Pages      static site in docs/
```

Marketing tables use their own `marketing_*` schemas, so they do not mix with tables from the original data/AI tracker. Both use the credentials in `jobs.bronze.conf`.

## Customise it

| To change | Edit |
|---|---|
| Search terms and page limits | `notebooks/01_ingest_adzuna.py` |
| Job title rules | `ORDER` and its patterns in `notebooks/03_silver_clean.py`; add an example to `CASES` |
| Skills | `src/skills_dictionary.py` **and** the copy in `notebooks/04_skills_extract.py` |
| Role names, colours and brand group; skill names | `docs/app.js` |

If you add or rename a role, update both notebook 03 and `docs/app.js`. The dashboard hides roles it does not recognise.

## Run it

**View the dashboard:**

```bash
python3 -m http.server 8000 --bind 127.0.0.1 --directory docs
```

Then open http://localhost:8000.

**Run the tests:**

```bash
pip install pytest==8.2.0
pytest tests/ -v
```

**Run the pipeline in Databricks:**

1. Get an `app_id` and `app_key` from [developer.adzuna.com](https://developer.adzuna.com).
2. Add this repo as a Databricks Git folder and run `notebooks/setup_uc.py`.
3. Upload these files to `/Volumes/jobs/bronze/conf/`. Never commit them:
   - `adzuna.json`: `{"app_id": "...", "app_key": "..."}`
   - `github.json`: `{"token": "...", "repo": "owner/repo"}`. Only notebook 06 needs this. Use a token limited to one repo, with **Contents: Read and write**.
4. Check your Adzuna request limit. A full run can make up to 1,410 successful search requests, plus 3 connection checks and any retries.
5. Run notebooks 01 to 05 in order, and check the excluded titles listed in 03.
6. Run 06 to publish. **It commits directly to the repo's default branch.**

Notebook 05 needs more than 500 jobs. For a small test, stop after 04.

## Limitations

- **Brand shares do not describe the whole market.** Brand searches go deeper than wider marketing searches, and both have page limits. Brand roles can look more common than they are. Notebook 01 lists the searches that reached their limit.
- **Jobs are sorted by title only.** Unusual titles can be missed or put in the wrong group.
- **Skill counts show mentions, not requirements.** Adzuna shortens job descriptions, so skills named later are missed.
- **Dates come from Adzuna** and may differ from the employer's posting date.
- **Listed jobs may already be closed.** They were in the search results at the last run.
- **Jobs in several cities can be counted more than once.** There is no remote-work filter.

## Tech stack

![Databricks](https://img.shields.io/badge/Databricks_Free_Edition-221F1A?style=flat-square&logo=databricks&logoColor=E56743)
![Python](https://img.shields.io/badge/Python-221F1A?style=flat-square&logo=python&logoColor=E3A23F)
![Delta Lake](https://img.shields.io/badge/Delta_Lake-221F1A?style=flat-square&logo=databricks&logoColor=6FA37F)
![PySpark](https://img.shields.io/badge/PySpark-221F1A?style=flat-square&logo=apachespark&logoColor=E56743)
![Databricks Workflows](https://img.shields.io/badge/Databricks_Workflows-221F1A?style=flat-square&logo=databricks&logoColor=E3A23F)
![GitHub Actions](https://img.shields.io/badge/GitHub_Actions-221F1A?style=flat-square&logo=githubactions&logoColor=6FA37F)
![GitHub Pages](https://img.shields.io/badge/GitHub_Pages-221F1A?style=flat-square&logo=github&logoColor=E56743)
![SQL](https://img.shields.io/badge/SQL-221F1A?style=flat-square&logo=postgresql&logoColor=6FA37F)
![pytest](https://img.shields.io/badge/pytest-221F1A?style=flat-square&logo=pytest&logoColor=6FA37F)
![JavaScript](https://img.shields.io/badge/Vanilla_JS-221F1A?style=flat-square&logo=javascript&logoColor=E3A23F)


## Credits and licence

Based on the [DACH data job market tracker](https://github.com/Chrisinho8/DACH-data-job-market) by Christoph Ruckensteiner.

MIT, see [LICENSE](LICENSE). The job data belongs to Adzuna and its source boards and is not covered by this licence.
