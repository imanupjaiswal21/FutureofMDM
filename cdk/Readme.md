# Post-MDM DQ Pipeline — AWS CDK

Provisions all infrastructure for the Post-MDM Data Quality pipeline.

## What gets deployed

| Resource | Name | Purpose |
|---|---|---|
| S3 Bucket | `dq-bucket-post-mdm` | Input files, scripts, output, logs |
| IAM Role | `PostMDMDQJobRole` | Shared by Lambda and Glue |
| Glue Job | `dq_validation_postmdm` | PySpark DQ scoring engine |
| Lambda | `dq-postmdm-trigger` | Triggers Glue job on S3 upload |
| SNS Topic | `dq-postmdm-alerts` | Email alerts for job status |
| CloudWatch Alarm | `dq-postmdm-glue-failure` | Fires if Glue job fails |

## Architecture

```
S3 input/customer/  ──┐
                       ├──► Lambda trigger ──► Glue DQ Job ──► S3 output/
S3 input/account/  ───┘         │                   │
                                 └──► SNS Alert      └──► SNS Alert
```

## Prerequisites

- Python 3.9+
- Node.js 18+ (required by CDK CLI)
- AWS CLI configured (`aws configure`)
- CDK CLI installed (`npm install -g aws-cdk`)

## Setup

```bash
# 1. Clone the repo
git clone https://github.com/<your-username>/FutureofMDM.git
cd FutureofMDM/cdk

# 2. Create virtual environment
python -m venv .venv
.venv\Scripts\activate        # Windows
# source .venv/bin/activate   # Mac/Linux

# 3. Install dependencies
pip install -r requirements.txt

# 4. Bootstrap CDK (one-time per account/region)
cdk bootstrap aws://<account-id>/us-east-1

# 5. Synthesise CloudFormation template
cdk synth

# 6. Deploy
cdk deploy
```

## Upload Glue script to S3 after deploy

```bash
aws s3 cp dq_post_mdm_job.py s3://dq-bucket-post-mdm/scripts/dq_post_mdm_job.py
aws s3 cp dq_rules_metadata_postmdm.csv s3://dq-bucket-post-mdm/dq_rules_metadata_postmdm/dq_rules_metadata_postmdm.csv
```

## Trigger a test run

Upload a file to the input prefix — Lambda fires automatically:
```bash
aws s3 cp customer_part001.csv s3://dq-bucket-post-mdm/input/customer/
```

## Destroy stack

```bash
cdk destroy
```

## Project structure

```
cdk/
├── app.py                    # CDK app entry point
├── cdk.json                  # CDK config
├── requirements.txt          # Python dependencies
├── stacks/
│   ├── __init__.py
│   └── dq_stack.py           # All infrastructure defined here
└── lambda/
    └── trigger.py            # Lambda handler — triggers Glue job
```