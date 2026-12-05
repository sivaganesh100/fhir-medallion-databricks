# Databricks notebook source
# 00_config — shared settings for the whole project.
# Every other notebook loads this with:  %run ./00_config
# Change values HERE only; no other notebook hardcodes names.

import json, uuid
import datetime as dt

# ---- Storage (Unity Catalog) ----
CATALOG = "workspace"
SCHEMAS = {
    "raw":    "fhir_raw",     # Raw layer: JSON files exactly as the API returned them (in a Volume)
    "bronze": "fhir_bronze",  # Bronze: raw JSON converted to Delta tables + metadata
    "silver": "fhir_silver",  # Silver: cleaned, flattened, deduplicated, SCD2 history
    "gold":   "fhir_gold",    # Gold: reporting views
    "meta":   "fhir_meta",    # Logs: API calls and pipeline runs
}
RAW_VOLUME = "api_responses"
RAW_ROOT = f"/Volumes/{CATALOG}/{SCHEMAS['raw']}/{RAW_VOLUME}"

# ---- Source API ----
FHIR_BASE_URL = "https://hapi.fhir.org/baseR4"
RESOURCES = ["Patient", "Encounter", "Observation", "Condition"]  # orchestration order from the PDF
PAGE_SIZE = 100               # records requested per page (_count)
MAX_PAGES_PER_WINDOW = 5      # safety cap per resource per day, keeps free-tier compute small
REQUEST_TIMEOUT_SECONDS = 60

# ---- Helper functions ----
def tbl(layer: str, name: str) -> str:
    """Full 3-part table name, e.g. tbl('bronze','patient') -> workspace.fhir_bronze.patient"""
    return f"{CATALOG}.{SCHEMAS[layer]}.{name}"

def now_utc():
    return dt.datetime.now(dt.timezone.utc)

print("Config loaded | catalog:", CATALOG, "| raw root:", RAW_ROOT)