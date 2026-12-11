"""Test DynamoDB connection and verify all expected tables exist.

Does NOT create tables — run setup_dynamodb.py first.
Run via: make test-dynamodb
"""
import sys

import boto3
from botocore.exceptions import ClientError, NoCredentialsError

from common.config import AWS_REGION, DEDUP_TABLE, FEATURES_TABLE

EXPECTED_TABLES = [FEATURES_TABLE, DEDUP_TABLE]


def get_resource():
    return boto3.resource("dynamodb", region_name=AWS_REGION)


def main():
    print("\nTesting DynamoDB connection...")
    try:
        dynamodb = get_resource()
        client = dynamodb.meta.client

        existing = client.list_tables()["TableNames"]
        print(f"✓ Connected — tables found: {existing or '(none)'}")

        all_ok = True
        for name in EXPECTED_TABLES:
            if name in existing:
                table = dynamodb.Table(name)
                table.load()
                print(f"✓ '{name}' — status: {table.table_status}")
            else:
                print(f"✗ '{name}' — MISSING (run: make setup-dynamodb)", file=sys.stderr)
                all_ok = False

        if not all_ok:
            sys.exit(1)

        print("\n✓ All checks passed\n")

    except NoCredentialsError:
        print("✗ No credentials found — check your .env file", file=sys.stderr)
        sys.exit(1)
    except ClientError as e:
        print(f"✗ AWS error: {e}", file=sys.stderr)
        sys.exit(1)


if __name__ == "__main__":
    main()
