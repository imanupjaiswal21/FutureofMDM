"""
stacks/dq_stack.py
==================
CDK Stack that provisions:
  1. S3 bucket          — input / output / config / logs
  2. IAM Role           — shared by Lambda and Glue
  3. Glue Job           — dq_post_mdm_job (PySpark)
  4. Lambda Function    — triggers the Glue job on S3 PUT events
  5. S3 Event Notif.    — fires Lambda when a new file lands in input/
  6. SNS Topic          — DQ alert emails
  7. CloudWatch Alarm   — alerts if Glue job fails
"""

from aws_cdk import (
    Stack,
    Duration,
    RemovalPolicy,
    aws_s3 as s3,
    aws_s3_notifications as s3n,
    aws_iam as iam,
    aws_glue as glue,
    aws_lambda as _lambda,
    aws_sns as sns,
    aws_sns_subscriptions as subs,
    aws_cloudwatch as cw,
    aws_cloudwatch_actions as cw_actions,
    CfnOutput,
)
from constructs import Construct


class PostMDMDQStack(Stack):

    def __init__(self, scope: Construct, construct_id: str, **kwargs):
        super().__init__(scope, construct_id, **kwargs)

        # ── 1. S3 Bucket ──────────────────────────────────────────────────────
        bucket = s3.Bucket(
            self, "DQBucket",
            bucket_name="dq-bucket-post-mdm",
            versioned=True,
            removal_policy=RemovalPolicy.RETAIN,
            lifecycle_rules=[
                s3.LifecycleRule(
                    id="expire-logs",
                    prefix="logs/",
                    expiration=Duration.days(90),
                )
            ],
        )

        # ── 2. SNS Topic for alerts ───────────────────────────────────────────
        alert_topic = sns.Topic(
            self, "DQAlertTopic",
            topic_name="dq-postmdm-alerts",
            display_name="Post-MDM DQ Alerts",
        )

        # Add email subscription (change to your email)
        alert_topic.add_subscription(
            subs.EmailSubscription("your-email@example.com")
        )

        # ── 3. IAM Role (shared by Lambda + Glue) ─────────────────────────────
        dq_role = iam.Role(
            self, "DQJobRole",
            role_name="PostMDMDQJobRole",
            assumed_by=iam.CompositePrincipal(
                iam.ServicePrincipal("glue.amazonaws.com"),
                iam.ServicePrincipal("lambda.amazonaws.com"),
            ),
            managed_policies=[
                iam.ManagedPolicy.from_aws_managed_policy_name(
                    "service-role/AWSGlueServiceRole"),
                iam.ManagedPolicy.from_aws_managed_policy_name(
                    "service-role/AWSLambdaBasicExecutionRole"),
            ],
        )

        # S3 permissions
        bucket.grant_read_write(dq_role)

        # SNS publish permission
        alert_topic.grant_publish(dq_role)

        # Glue Catalog read permission
        dq_role.add_to_policy(iam.PolicyStatement(
            actions=[
                "glue:GetTable",
                "glue:GetTables",
                "glue:GetDatabase",
                "glue:GetPartitions",
                "glue:StartJobRun",
                "glue:GetJobRun",
                "glue:GetJob",
            ],
            resources=["*"],
        ))

        # CloudWatch Logs
        dq_role.add_to_policy(iam.PolicyStatement(
            actions=[
                "logs:CreateLogGroup",
                "logs:CreateLogStream",
                "logs:PutLogEvents",
            ],
            resources=["*"],
        ))

        # ── 4. Glue Job ───────────────────────────────────────────────────────
        glue_job = glue.CfnJob(
            self, "DQGlueJob",
            name="dq_validation_postmdm",
            role=dq_role.role_arn,
            command=glue.CfnJob.JobCommandProperty(
                name="glueetl",
                script_location=f"s3://{bucket.bucket_name}/scripts/dq_post_mdm_job.py",
                python_version="3",
            ),
            glue_version="4.0",
            worker_type="G.1X",
            number_of_workers=2,
            timeout=60,                         # minutes
            max_retries=0,
            default_arguments={
                "--job-language"                : "python",
                "--enable-metrics"              : "true",
                "--enable-continuous-cloudwatch-log": "true",
                "--rules_database"              : "post_mdm_dq_db",
                "--rules_table"                 : "dq_rules_metadata_postmdm",
                "--customer_input_path"         : f"s3://{bucket.bucket_name}/input/customer/",
                "--account_input_path"          : f"s3://{bucket.bucket_name}/input/account/",
                "--output_path"                 : f"s3://{bucket.bucket_name}/output/dq_results/",
                "--user_id"                     : "pipeline-svc",
                "--sns_topic_arn"               : alert_topic.topic_arn,
                "--log_table_path"              : f"s3://{bucket.bucket_name}/logs/execution_log/",
            },
        )

        # ── 5. Lambda Function (triggers Glue job on S3 PUT) ──────────────────
        trigger_lambda = _lambda.Function(
            self, "DQTriggerLambda",
            function_name="dq-postmdm-trigger",
            runtime=_lambda.Runtime.PYTHON_3_12,
            handler="trigger.handler",
            code=_lambda.Code.from_asset("lambda"),
            role=dq_role,
            timeout=Duration.seconds(30),
            environment={
                "GLUE_JOB_NAME"          : glue_job.name,
                "CUSTOMER_INPUT_PATH"    : f"s3://{bucket.bucket_name}/input/customer/",
                "ACCOUNT_INPUT_PATH"     : f"s3://{bucket.bucket_name}/input/account/",
                "OUTPUT_PATH"            : f"s3://{bucket.bucket_name}/output/dq_results/",
                "RULES_DATABASE"         : "post_mdm_dq_db",
                "RULES_TABLE"            : "dq_rules_metadata_postmdm",
                "SNS_TOPIC_ARN"          : alert_topic.topic_arn,
                "LOG_TABLE_PATH"         : f"s3://{bucket.bucket_name}/logs/execution_log/",
            },
        )

        # ── 6. S3 Event Notification → Lambda ─────────────────────────────────
        # Fires when any file is uploaded to input/customer/ or input/account/
        bucket.add_event_notification(
            s3.EventType.OBJECT_CREATED,
            s3n.LambdaDestination(trigger_lambda),
            s3.NotificationKeyFilter(prefix="input/customer/"),
        )

        bucket.add_event_notification(
            s3.EventType.OBJECT_CREATED,
            s3n.LambdaDestination(trigger_lambda),
            s3.NotificationKeyFilter(prefix="input/account/"),
        )

        # ── 7. CloudWatch Alarm — Glue job failure ────────────────────────────
        glue_failure_alarm = cw.Alarm(
            self, "GlueJobFailureAlarm",
            alarm_name="dq-postmdm-glue-failure",
            alarm_description="Glue DQ job failed",
            metric=cw.Metric(
                namespace="Glue",
                metric_name="glue.driver.aggregate.numFailedTasks",
                dimensions_map={"JobName": glue_job.name},
                period=Duration.minutes(5),
                statistic="Sum",
            ),
            threshold=1,
            evaluation_periods=1,
            comparison_operator=cw.ComparisonOperator.GREATER_THAN_OR_EQUAL_TO_THRESHOLD,
        )

        glue_failure_alarm.add_alarm_action(
            cw_actions.SnsAction(alert_topic)
        )

        # ── Outputs ───────────────────────────────────────────────────────────
        CfnOutput(self, "BucketName",
                  value=bucket.bucket_name,
                  description="DQ S3 Bucket")

        CfnOutput(self, "GlueJobName",
                  value=glue_job.name,
                  description="Glue DQ Job name")

        CfnOutput(self, "LambdaName",
                  value=trigger_lambda.function_name,
                  description="Lambda trigger function name")

        CfnOutput(self, "SNSTopicArn",
                  value=alert_topic.topic_arn,
                  description="SNS alert topic ARN")