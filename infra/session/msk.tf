# MSK is a managed Kafka cluster. AWS runs the brokers; you create topics
# and produce/consume as normal. No servers to patch or restart.
#
# Two brokers, one per AZ — if one AZ goes down, the other keeps running.
# Both sit in private subnets; nothing outside the VPC can reach them.

resource "aws_msk_cluster" "main" {
  cluster_name           = "xlrp-msk"
  kafka_version          = "3.8.x"   # Express broker version — eu-north-1 only supports Express
  number_of_broker_nodes = 2

  broker_node_group_info {
    instance_type = "kafka.m7g.large" # smallest Express broker instance type (Graviton3)

    # One broker per subnet, so one broker per AZ.
    client_subnets = [
      aws_subnet.private_a.id,
      aws_subnet.private_b.id,
    ]

    security_groups = [aws_security_group.msk.id]

    storage_info {
      ebs_storage_info {
        volume_size = 20 # GB per broker — holds message data until retention expires
      }
    }
  }

  # Plaintext only — no TLS. Fine for a private VPC where the network
  # itself is the security boundary. TLS adds latency and cert management.
  encryption_info {
    encryption_in_transit {
      client_broker = "PLAINTEXT"
      in_cluster    = true # broker-to-broker traffic is still encrypted
    }
  }

  # Publish broker logs to CloudWatch so you can see errors and activity
  # in the console without extra tooling.
  logging_info {
    broker_logs {
      cloudwatch_logs {
        enabled   = true
        log_group = "/xlrp/msk"
      }
    }
  }

  tags = { project = "xlrp" }
}

# CloudWatch log group for MSK broker logs.
# MSK won't create this automatically — if it doesn't exist the apply fails.
resource "aws_cloudwatch_log_group" "msk" {
  name              = "/xlrp/msk"
  retention_in_days = 7 # keep a week of logs, then delete automatically

  tags = { project = "xlrp" }
}
