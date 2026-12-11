# Databricks notebook source
# Shared settings. Run with %run ./00_config from the other notebooks.
import os
import sys

# make src/lakehouse importable when the repo is a Databricks Git folder
sys.path.append(os.path.abspath("../src"))

CATALOG = "workspace"          # default catalog in Databricks Free Edition
RAW_PATH = f"/Volumes/{CATALOG}/olist_raw/files"   # upload the Olist CSVs here
BRONZE, SILVER, GOLD = "olist_bronze", "olist_silver", "olist_gold"

for schema in ("olist_raw", BRONZE, SILVER, GOLD):
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.{schema}")
spark.sql(f"CREATE VOLUME IF NOT EXISTS {CATALOG}.olist_raw.files")

def table(layer: str, name: str) -> str:
    return f"{CATALOG}.{layer}.{name}"
