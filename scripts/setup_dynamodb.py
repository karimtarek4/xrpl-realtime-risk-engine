"""Create all DynamoDB tables for the XRPL risk engine.

Idempotent — safe to run multiple times, skips tables that already exist.
Run once before starting the pipeline: make setup-dynamodb
"""
import os
import sys

import boto3
from botocore.exceptions import ClientError, NoCredentialsError
from dotenv import load_dotenv

load_dotenv()

TABLES = [
    {
        "name": "features",
        "key_schema": [
            {"AttributeName": "account_id", "KeyType": "HASH"},
            {"AttributeName": "feature_set", "KeyType": "RANGE"},
        ],
        "attribute_definitions": [
            {"AttributeName": "account_id", "AttributeType": "S"},
            {"AttributeName": "feature_set", "AttributeType": "S"},
        ],
        "ttl_attribute": "expires_at",
    },
    {
        "name": "dedup",
        "key_schema": [
            {"AttributeName": "event_id", "KeyType": "HASH"},
        ],
        "attribute_definitions": [
            {"AttributeName": "event_id", "AttributeType": "S"},
        ],
        "ttl_attribute": "expires_at",
    },
]


def get_resource():
    return boto3.resource(
        "dynamodb",
        region_name=os.getenv("AWS_REGION", "eu-north-1"),
        aws_access_key_id=os.getenv("AWS_ACCESS_KEY_ID"),
        aws_secret_access_key=os.getenv("AWS_SECRET_ACCESS_KEY"),
    )


def setup_table(dynamodb, spec):
    client = dynamodb.meta.client
    name = spec["name"]

    existing = client.list_tables()["TableNames"]
    if name in existing:
        table = dynamodb.Table(name)
        table.load()
        print(f"✓ '{name}' already exists — status: {table.table_status}")
        return

    print(f"  Creating '{name}'...")
    table = dynamodb.create_table(
        TableName=name,
        KeySchema=spec["key_schema"],
        AttributeDefinitions=spec["attribute_definitions"],
        BillingMode="PAY_PER_REQUEST",
    )
    table.wait_until_exists()

    client.update_time_to_live(
        TableName=name,
        TimeToLiveSpecification={
            "Enabled": True,
            "AttributeName": spec["ttl_attribute"],
        },
    )
    print(f"✓ '{name}' created with TTL on '{spec['ttl_attribute']}'")


def main():
    print("\nSetting up DynamoDB tables...")
    try:
        dynamodb = get_resource()
        for spec in TABLES:
            setup_table(dynamodb, spec)
        print("\n✓ All tables ready\n")
    except NoCredentialsError:
        print("✗ No credentials found — check your .env file", file=sys.stderr)
        sys.exit(1)
    except ClientError as e:
        print(f"✗ AWS error: {e}", file=sys.stderr)
        sys.exit(1)


if __name__ == "__main__":
    main()
