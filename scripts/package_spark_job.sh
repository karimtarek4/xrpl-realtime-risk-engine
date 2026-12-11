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

# Install only packages not pre-installed on EMR Serverless.
# EMR ships boto3/botocore — bundling them causes version conflicts with urllib3.
# Only add pyyaml and aiokafka which are not in the EMR runtime.
echo "Installing packages..."
pip install --quiet pyyaml aiokafka -t "$DIST/packages"

cd "$ROOT"
zip -r "$DIST/dependencies.zip" common/ risk_engine/ -x "**/__pycache__/*" -x "**/*.pyc"
cd "$DIST/packages"
zip -r "$ROOT/$DIST/dependencies.zip" . -x "**/__pycache__/*" -x "**/*.pyc" -x "*.dist-info/*"
cd "$ROOT"

echo ""
echo "✓ dist/job.py"
echo "✓ dist/dependencies.zip"
echo ""
echo "Next: upload to S3:"
echo "  aws s3 cp dist/job.py s3://<bucket>/jobs/job.py"
echo "  aws s3 cp dist/dependencies.zip s3://<bucket>/jobs/dependencies.zip"
