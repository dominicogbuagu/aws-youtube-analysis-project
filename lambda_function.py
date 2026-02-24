import os
import urllib.parse

import awswrangler as wr
import pandas as pd

# ---- Environment configuration (set in Lambda configuration) ----
S3_CLEANSED_LAYER_PATH = os.environ["s3_cleansed_layer"]           # e.g. "s3://my-bucket/cleansed/items/"
GLUE_DATABASE_NAME = os.environ["glue_catalog_db_name"]            # e.g. "my_glue_db"
GLUE_TABLE_NAME = os.environ["glue_catalog_table_name"]            # e.g. "items_table"
WRITE_OPERATION_MODE = os.environ["write_data_operation"]          # e.g. "append" | "overwrite" | "overwrite_partitions"


def _get_s3_object_location(event: dict) -> tuple[str, str, str]:
    """
    Extract bucket, key, and full S3 URI from an S3 put event.

    Returns:
        (bucket, key, s3_uri)
    """
    record = event["Records"][0]
    bucket = record["s3"]["bucket"]["name"]

    # S3 event keys can be URL-encoded (spaces, special chars, etc.)
    key = urllib.parse.unquote_plus(
        record["s3"]["object"]["key"],
        encoding="utf-8",
    )

    s3_uri = f"s3://{bucket}/{key}"
    return bucket, key, s3_uri


def lambda_handler(event, context):
    """
    Lambda entry point:
      1) Reads a JSON file from the S3 object that triggered the event
      2) Normalizes the 'items' field into tabular form
      3) Writes the result to S3 in Parquet format as a dataset
      4) Updates/creates the Glue Catalog table metadata accordingly

    Output:
      Returns the awswrangler to_parquet() response (same as original behavior).
    """
    bucket, key, source_s3_uri = _get_s3_object_location(event)

    try:
        # ---- Step 1: Read raw JSON from the triggering S3 object ----
        # Expected: JSON has a top-level key named "items"
        df_raw = wr.s3.read_json(path=source_s3_uri)

        # ---- Step 2: Normalize/flatten the 'items' into a DataFrame ----
        # This keeps the same behavior as: pd.json_normalize(df_raw['items'])
        df_items = pd.json_normalize(df_raw["items"])

        # ---- Step 3: Write to cleansed layer as a Parquet dataset + Glue table ----
        wr_response = wr.s3.to_parquet(
            df=df_items,
            path=S3_CLEANSED_LAYER_PATH,
            dataset=True,
            database=GLUE_DATABASE_NAME,
            table=GLUE_TABLE_NAME,
            mode=WRITE_OPERATION_MODE,
        )

        # Return the same response object as awswrangler produced (same output pattern)
        return wr_response

    except Exception as exc:
        # Keep error messaging similar, but clearer
        print(exc)
        print(
            f"Error reading object '{key}' from bucket '{bucket}'. "
            "Verify the object exists and the Lambda is in the same region as the bucket."
        )
        raise