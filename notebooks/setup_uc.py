# Databricks notebook source
# MAGIC %md
# MAGIC # Setup
# MAGIC Marketing data lives in its own `marketing_*` schemas, so it can
# MAGIC never mix with tables from the original data/AI tracker. Only the
# MAGIC credentials volume, `jobs.bronze.conf`, is shared.

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE CATALOG IF NOT EXISTS jobs;
# MAGIC CREATE SCHEMA IF NOT EXISTS jobs.bronze;
# MAGIC CREATE SCHEMA IF NOT EXISTS jobs.marketing_bronze;
# MAGIC CREATE SCHEMA IF NOT EXISTS jobs.marketing_silver;
# MAGIC CREATE SCHEMA IF NOT EXISTS jobs.marketing_gold;

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE VOLUME IF NOT EXISTS jobs.bronze.conf;
# MAGIC CREATE VOLUME IF NOT EXISTS jobs.marketing_bronze.raw;
# MAGIC CREATE VOLUME IF NOT EXISTS jobs.marketing_bronze.checkpoints;
