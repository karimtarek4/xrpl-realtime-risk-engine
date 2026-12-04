#!/usr/bin/env bash
# Package the Spark job and its dependencies for EMR Serverless.
#
# Output:
#   dist/job.py            — entry point submitted to EMR
#   dist/dependencies.zip  — common/ and risk_engine/ on the Spark Python path
#
# Run: make package-spark

set -euo pipefail

DIST="dist"
ROOT="$(cd "$(dirname "$0")/.." && pwd)"

echo "Packaging Spark job..."

rm -rf "$DIST" && mkdir -p "$DIST"

cp "$ROOT/consumers/speed_layer/job.py" "$DIST/job.py"

cd "$ROOT"
zip -r "$DIST/dependencies.zip" common/ risk_engine/ -x "**/__pycache__/*" -x "**/*.pyc"

echo ""
echo "✓ dist/job.py"
echo "✓ dist/dependencies.zip"
echo ""
echo "Next: upload to S3 once the bucket is provisioned (Phase 2c)."
echo "  aws s3 cp dist/job.py s3://<bucket>/spark/job.py"
echo "  aws s3 cp dist/dependencies.zip s3://<bucket>/spark/dependencies.zip"
