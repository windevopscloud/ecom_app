"""Read a JSON secret from AWS Secrets Manager with the pod's IAM role (IRSA)."""
import json
import os

import boto3


def get_json_secret(name: str) -> dict:
    client = boto3.client("secretsmanager", region_name=os.getenv("AWS_REGION", "us-east-1"))
    return json.loads(client.get_secret_value(SecretId=name)["SecretString"])
