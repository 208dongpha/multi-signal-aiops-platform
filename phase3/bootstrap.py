"""Create the local S3 bucket and Polaris catalog for Phase 3 (idempotent)."""

from __future__ import annotations

import os
import sys

import boto3
import requests
from botocore.exceptions import ClientError


def create_bucket() -> None:
    client = boto3.client(
        "s3",
        endpoint_url=os.environ["S3_ENDPOINT"],
        aws_access_key_id=os.environ["S3_ACCESS_KEY"],
        aws_secret_access_key=os.environ["S3_SECRET_KEY"],
        region_name=os.environ.get("S3_REGION", "us-east-1"),
    )
    bucket = os.environ["POLARIS_BUCKET"]
    try:
        client.head_bucket(Bucket=bucket)
        print(f"bucket {bucket} exists")
        return
    except ClientError:
        pass
    client.create_bucket(Bucket=bucket)
    print(f"bucket {bucket} created")


def create_catalog() -> None:
    base = os.environ["POLARIS_MANAGEMENT_URI"].rstrip("/")
    token_response = requests.post(
        f"{os.environ['POLARIS_URI'].rstrip('/')}/v1/oauth/tokens",
        data={
            "grant_type": "client_credentials",
            "client_id": os.environ["POLARIS_CLIENT_ID"],
            "client_secret": os.environ["POLARIS_CLIENT_SECRET"],
            "scope": "PRINCIPAL_ROLE:ALL",
        },
        timeout=30,
    )
    token_response.raise_for_status()
    headers = {"Authorization": f"Bearer {token_response.json()['access_token']}"}
    name = os.environ["POLARIS_WAREHOUSE"]
    existing = requests.get(f"{base}/catalogs/{name}", headers=headers, timeout=30)
    if existing.status_code == 200:
        print(f"catalog {name} exists")
        return
    if existing.status_code != 404:
        existing.raise_for_status()

    location = f"s3://{os.environ['POLARIS_BUCKET']}/{name}"
    endpoint = os.environ["S3_INTERNAL_ENDPOINT"]
    body = {
        "catalog": {
            "name": name,
            "type": "INTERNAL",
            "readOnly": False,
            "properties": {
                "default-base-location": location,
                "s3.endpoint": endpoint,
                "s3.path-style-access": "true",
            },
            "storageConfigInfo": {
                "storageType": "S3",
                "allowedLocations": [location],
                "roleArn": "arn:aws:iam::000000000000:role/phase3-local",
                "region": os.environ.get("S3_REGION", "us-east-1"),
                "endpoint": endpoint,
                "pathStyleAccess": True,
                "stsUnavailable": True,
                "kmsUnavailable": True,
            },
        }
    }
    created = requests.post(f"{base}/catalogs", headers=headers, json=body, timeout=30)
    created.raise_for_status()
    print(f"catalog {name} created")


def main() -> None:
    create_bucket()
    create_catalog()


if __name__ == "__main__":
    try:
        main()
    except Exception as exc:  # keep the failure visible to compose
        print(f"bootstrap failed: {type(exc).__name__}: {exc}", file=sys.stderr)
        raise
