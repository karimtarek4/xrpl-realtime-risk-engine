# Two DynamoDB tables used by the pipeline.
#
# features — the Spark job writes velocity features here (e.g. payment count
#             and total amount for an account in the last 60 s). The alerter
#             reads from it to decide whether to fire.
#
# dedup     — the validator writes the event_id of every payment it processes.
#             Before writing, it checks this table. If the ID is already there,
#             it drops the duplicate and moves on.

resource "aws_dynamodb_table" "features" {
  name         = "features"
  billing_mode = "PAY_PER_REQUEST" # no capacity planning — AWS scales automatically

  # Every row is identified by who (account_id) + which set of features
  # (feature_set, e.g. "60s" or "300s"). You need both to find one row.
  hash_key  = "account_id"
  range_key = "feature_set"

  attribute {
    name = "account_id"
    type = "S"
  }

  attribute {
    name = "feature_set"
    type = "S"
  }

  # TTL — when expires_at (Unix timestamp) passes, DynamoDB deletes the row
  # automatically. The Spark job sets this so stale features don't linger.
  ttl {
    attribute_name = "expires_at"
    enabled        = true
  }

  lifecycle {
    prevent_destroy = true
  }

  tags = {
    project = "xlrp"
  }
}

resource "aws_dynamodb_table" "dedup" {
  name         = "dedup"
  billing_mode = "PAY_PER_REQUEST"

  # Each payment has a unique event_id (set by the validator). One key is
  # enough — there are no sub-rows to look up within a single event.
  hash_key = "event_id"

  attribute {
    name = "event_id"
    type = "S"
  }

  lifecycle {
    prevent_destroy = true
  }

  tags = {
    project = "xlrp"
  }
}
