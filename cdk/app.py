#!/usr/bin/env python3
"""
Post-MDM DQ Pipeline — CDK App Entry Point
============================================
Instantiates the DQ infrastructure stack.

Usage:
    pip install -r requirements.txt
    cdk bootstrap
    cdk deploy
"""

import aws_cdk as cdk
from stacks.dq_stack import PostMDMDQStack

app = cdk.App()

PostMDMDQStack(
    app,
    "PostMDMDQStack",
    env=cdk.Environment(
        account=app.node.try_get_context("account"),
        region=app.node.try_get_context("region") or "ap-south-1",
    ),
    description="Post-MDM Data Quality Pipeline — Lambda trigger + Glue DQ job",
)

app.synth()
