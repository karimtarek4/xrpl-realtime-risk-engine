# EMR Serverless runs Spark jobs without managing servers. You submit a job,
# AWS finds workers, runs it, then releases them. You pay only for the time
# the job is actually running — no idle broker cost like MSK.
#
# The network config (subnets + security group) is set at application creation
# and cannot be changed later. Getting this wrong means workers start in a
# network with no route to MSK — the job connects to localhost instead.
# This was the root cause of the Phase 2 MSK timeout bug.

resource "aws_emrserverless_application" "spark" {
  name          = "xlrp-spark"
  release_label = "emr-7.3.0"
  type          = "SPARK"

  network_configuration {
    # Workers land in private subnets — same network as MSK brokers.
    # Both subnets are listed so AWS can schedule workers in either AZ.
    subnet_ids = [
      aws_subnet.private_a.id,
      aws_subnet.private_b.id,
    ]

    # xlrp-emr security group allows egress to Kafka (9092), S3, and
    # DynamoDB. Workers need all three to run the Spark job.
    security_group_ids = [aws_security_group.emr.id]
  }

  # Auto-stop shuts the application down after 15 minutes of no activity.
  # Without this, a started-but-idle application still accrues charges.
  auto_stop_configuration {
    enabled              = true
    idle_timeout_minutes = 15
  }

  tags = { project = "xlrp" }
}
