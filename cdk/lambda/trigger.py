"""
lambda/trigger.py
==================
Lambda function triggered by S3 PUT events on input/customer/ or input/account/.
Starts the Glue DQ job with all required parameters.

Trigger  : S3 ObjectCreated event
Action   : boto3 start_job_run → dq_validation_postmdm
"""

import os
import json
import boto3

glue_client = boto3.client("glue")
sns_client  = boto3.client("sns")

GLUE_JOB_NAME       = os.environ["GLUE_JOB_NAME"]
CUSTOMER_INPUT_PATH = os.environ["CUSTOMER_INPUT_PATH"]
ACCOUNT_INPUT_PATH  = os.environ["ACCOUNT_INPUT_PATH"]
OUTPUT_PATH         = os.environ["OUTPUT_PATH"]
RULES_DATABASE      = os.environ["RULES_DATABASE"]
RULES_TABLE         = os.environ["RULES_TABLE"]
SNS_TOPIC_ARN       = os.environ["SNS_TOPIC_ARN"]
LOG_TABLE_PATH      = os.environ["LOG_TABLE_PATH"]


def handler(event, context):
    """
    Entry point for S3 trigger events.

    Extracts the bucket and key from the S3 event, determines which
    entity (Customer / Account) was uploaded, then starts the Glue job.
    """
    print(f"[Lambda] Received event: {json.dumps(event)}")

    # Parse S3 event
    records = event.get("Records", [])
    if not records:
        print("[Lambda] No records in event — exiting")
        return {"statusCode": 200, "body": "No records"}

    for record in records:
        bucket = record["s3"]["bucket"]["name"]
        key    = record["s3"]["object"]["key"]

        print(f"[Lambda] New file detected: s3://{bucket}/{key}")

        # Determine which entity triggered the event
        if "input/customer/" in key:
            entity = "Customer"
        elif "input/account/" in key:
            entity = "Account"
        else:
            print(f"[Lambda] Key '{key}' not in a watched prefix — skipping")
            continue

        print(f"[Lambda] Entity: {entity} — starting Glue job: {GLUE_JOB_NAME}")

        try:
            response = glue_client.start_job_run(
                JobName=GLUE_JOB_NAME,
                Arguments={
                    "--rules_database"      : RULES_DATABASE,
                    "--rules_table"         : RULES_TABLE,
                    "--customer_input_path" : CUSTOMER_INPUT_PATH,
                    "--account_input_path"  : ACCOUNT_INPUT_PATH,
                    "--output_path"         : OUTPUT_PATH,
                    "--user_id"             : "lambda-trigger",
                    "--sns_topic_arn"       : SNS_TOPIC_ARN,
                    "--log_table_path"      : LOG_TABLE_PATH,
                }
            )

            job_run_id = response["JobRunId"]
            print(f"[Lambda] Glue job started. JobRunId: {job_run_id}")

            # Notify via SNS that job was triggered
            sns_client.publish(
                TopicArn=SNS_TOPIC_ARN,
                Subject=f"[DQ TRIGGERED] {GLUE_JOB_NAME}",
                Message=(
                    f"DQ Glue job triggered by S3 upload.\n\n"
                    f"File     : s3://{bucket}/{key}\n"
                    f"Entity   : {entity}\n"
                    f"Job      : {GLUE_JOB_NAME}\n"
                    f"Run ID   : {job_run_id}\n"
                )
            )

        except Exception as exc:
            print(f"[Lambda] ERROR starting Glue job: {exc}")
            sns_client.publish(
                TopicArn=SNS_TOPIC_ARN,
                Subject=f"[DQ ERROR] Lambda failed to start {GLUE_JOB_NAME}",
                Message=f"Error: {str(exc)}\nFile: s3://{bucket}/{key}"
            )
            raise

    return {"statusCode": 200, "body": "Glue job triggered successfully"}