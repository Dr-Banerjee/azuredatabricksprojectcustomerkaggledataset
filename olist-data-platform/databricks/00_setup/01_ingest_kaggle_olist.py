# Databricks notebook source
# Downloads the Olist dataset from Kaggle into the landing volume.
# Run once during setup, before 02_split_historical_and_stream.

# COMMAND ----------

import os
import tempfile
import zipfile

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

DOWNLOAD_URL = "https://www.kaggle.com/api/v1/datasets/download/olistbr/brazilian-ecommerce"
TARGET_DIR = "/Volumes/olist/raw/landing/kaggle_full"
EXPECTED_FILES = {
    "olist_customers_dataset.csv",
    "olist_geolocation_dataset.csv",
    "olist_order_items_dataset.csv",
    "olist_order_payments_dataset.csv",
    "olist_order_reviews_dataset.csv",
    "olist_orders_dataset.csv",
    "olist_products_dataset.csv",
    "olist_sellers_dataset.csv",
    "product_category_name_translation.csv",
}

# Name of the secret that holds the Kaggle API token
dbutils.widgets.text("kaggle_secret_key", "kaggle-api-token")
kaggle_token = dbutils.secrets.get(
    scope="olist-kv-scope", key=dbutils.widgets.get("kaggle_secret_key")
)

# COMMAND ----------

# Retries temporary errors only. A wrong token (401/403) fails immediately.
retry_policy = Retry(
    total=3,
    backoff_factor=1,
    status_forcelist=(429, 500, 502, 503, 504),
    allowed_methods=frozenset(["GET"]),
)
session = requests.Session()
session.mount("https://", HTTPAdapter(max_retries=retry_policy))

os.makedirs(TARGET_DIR, exist_ok=True)

# The ZIP is stored in a temporary folder, so a failed download leaves nothing behind
with tempfile.TemporaryDirectory() as temp_dir:
    zip_path = os.path.join(temp_dir, "olist.zip")

    with session.get(
        DOWNLOAD_URL,
        headers={"Authorization": f"Bearer {kaggle_token}"},
        stream=True,
        timeout=120,
    ) as response:
        response.raise_for_status()
        with open(zip_path, "wb") as zip_file:
            for chunk in response.iter_content(chunk_size=1024 * 1024):
                zip_file.write(chunk)

    with zipfile.ZipFile(zip_path) as archive:
        archive.extractall(TARGET_DIR)

# COMMAND ----------

missing_files = EXPECTED_FILES - set(os.listdir(TARGET_DIR))
if missing_files:
    raise FileNotFoundError(f"Missing after download: {sorted(missing_files)}")

print(f"All {len(EXPECTED_FILES)} CSV files are in {TARGET_DIR}")
