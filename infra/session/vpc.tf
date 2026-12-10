# The VPC is your private section of AWS's network. Nothing inside it is
# reachable from the internet unless you explicitly open a route.
#
# Address space: 10.0.0.0/16 gives us 65,536 addresses to slice into subnets.
#
# Subnet layout:
#   public  10.0.1.0/24  eu-north-1a  — ECS tasks (need internet for XRPL + ECR)
#   public  10.0.2.0/24  eu-north-1b  — ECS tasks (second AZ for resilience)
#   private 10.0.3.0/24  eu-north-1a  — MSK brokers + EMR workers
#   private 10.0.4.0/24  eu-north-1b  — MSK brokers + EMR workers
#
# MSK requires brokers in at least two AZs. EMR workers land wherever AWS
# schedules them — both subnets are passed so it has options.

resource "aws_vpc" "main" {
  cidr_block = "10.0.0.0/16"

  # Needed so instances can resolve AWS service hostnames like
  # s3.eu-north-1.amazonaws.com inside the VPC.
  enable_dns_support   = true
  enable_dns_hostnames = true

  tags = { Name = "xlrp", project = "xlrp" }
}

# ---------------------------------------------------------------------------
# Subnets
# ---------------------------------------------------------------------------

resource "aws_subnet" "public_a" {
  vpc_id            = aws_vpc.main.id
  cidr_block        = "10.0.1.0/24"
  availability_zone = "eu-north-1a"

  # Every instance launched here gets a public IP automatically.
  # ECS tasks need this to reach the internet without a NAT gateway.
  map_public_ip_on_launch = true

  tags = { Name = "xlrp-public-a", project = "xlrp" }
}

resource "aws_subnet" "public_b" {
  vpc_id                  = aws_vpc.main.id
  cidr_block              = "10.0.2.0/24"
  availability_zone       = "eu-north-1b"
  map_public_ip_on_launch = true

  tags = { Name = "xlrp-public-b", project = "xlrp" }
}

resource "aws_subnet" "private_a" {
  vpc_id            = aws_vpc.main.id
  cidr_block        = "10.0.3.0/24"
  availability_zone = "eu-north-1a"

  tags = { Name = "xlrp-private-a", project = "xlrp" }
}

resource "aws_subnet" "private_b" {
  vpc_id            = aws_vpc.main.id
  cidr_block        = "10.0.4.0/24"
  availability_zone = "eu-north-1b"

  tags = { Name = "xlrp-private-b", project = "xlrp" }
}

# ---------------------------------------------------------------------------
# Internet gateway + routing
# ---------------------------------------------------------------------------

# The internet gateway is the door between the VPC and the public internet.
# Without it, even public subnets can't reach the outside world.
resource "aws_internet_gateway" "main" {
  vpc_id = aws_vpc.main.id

  tags = { Name = "xlrp", project = "xlrp" }
}

# Route table for public subnets: send all non-local traffic (0.0.0.0/0)
# out through the internet gateway.
resource "aws_route_table" "public" {
  vpc_id = aws_vpc.main.id

  route {
    cidr_block = "0.0.0.0/0"
    gateway_id = aws_internet_gateway.main.id
  }

  tags = { Name = "xlrp-public", project = "xlrp" }
}

# Wire both public subnets to the public route table.
resource "aws_route_table_association" "public_a" {
  subnet_id      = aws_subnet.public_a.id
  route_table_id = aws_route_table.public.id
}

resource "aws_route_table_association" "public_b" {
  subnet_id      = aws_subnet.public_b.id
  route_table_id = aws_route_table.public.id
}

# Private subnets get their own route table with no internet route.
# We need an explicit route table (not the VPC default) so we can attach
# VPC endpoints to it and route S3/DynamoDB traffic through them.
resource "aws_route_table" "private" {
  vpc_id = aws_vpc.main.id

  tags = { Name = "xlrp-private", project = "xlrp" }
}

resource "aws_route_table_association" "private_a" {
  subnet_id      = aws_subnet.private_a.id
  route_table_id = aws_route_table.private.id
}

resource "aws_route_table_association" "private_b" {
  subnet_id      = aws_subnet.private_b.id
  route_table_id = aws_route_table.private.id
}

# ---------------------------------------------------------------------------
# VPC endpoints — private tunnels to S3 and DynamoDB
# ---------------------------------------------------------------------------

# Gateway endpoints are free and work by injecting a route into your route
# table. Traffic to S3/DynamoDB never leaves the AWS network — it goes
# through the endpoint instead of out to the internet.
#
# We attach each endpoint to both route tables so both ECS (public subnets)
# and EMR (private subnets) use the private path.

resource "aws_vpc_endpoint" "s3" {
  vpc_id            = aws_vpc.main.id
  service_name      = "com.amazonaws.eu-north-1.s3"
  vpc_endpoint_type = "Gateway"
  route_table_ids   = [aws_route_table.public.id, aws_route_table.private.id]

  tags = { Name = "xlrp-s3", project = "xlrp" }
}

resource "aws_vpc_endpoint" "dynamodb" {
  vpc_id            = aws_vpc.main.id
  service_name      = "com.amazonaws.eu-north-1.dynamodb"
  vpc_endpoint_type = "Gateway"
  route_table_ids   = [aws_route_table.public.id, aws_route_table.private.id]

  tags = { Name = "xlrp-dynamodb", project = "xlrp" }
}

# ---------------------------------------------------------------------------
# Security groups
# ---------------------------------------------------------------------------

# MSK — allows Kafka connections (port 9092) from anything inside the VPC.
# ECS tasks and EMR workers are both inside the VPC, so both can connect.
resource "aws_security_group" "msk" {
  name        = "xlrp-msk"
  description = "Kafka plaintext access from within the VPC"
  vpc_id      = aws_vpc.main.id

  ingress {
    description = "Kafka plaintext - VPC internal + bastion"
    from_port   = 9092
    to_port     = 9092
    protocol    = "tcp"
    cidr_blocks = [aws_vpc.main.cidr_block]
  }

  egress {
    description = "Allow all outbound"
    from_port   = 0
    to_port     = 0
    protocol    = "-1"
    cidr_blocks = ["0.0.0.0/0"]
  }

  tags = { Name = "xlrp-msk", project = "xlrp" }
}

# EMR — workers need to reach MSK (9092) inside the VPC and S3/DynamoDB
# over HTTPS (443). Instead of allowing all of 0.0.0.0/0, we lock egress
# to the prefix lists published by AWS for S3 and DynamoDB — these are
# managed lists of the exact IP ranges those services use. Any other
# destination is blocked, even if someone misconfigures a route.
resource "aws_security_group" "emr" {
  name        = "xlrp-emr"
  description = "EMR Serverless worker egress"
  vpc_id      = aws_vpc.main.id

  egress {
    description = "Kafka plaintext"
    from_port   = 9092
    to_port     = 9092
    protocol    = "tcp"
    cidr_blocks = [aws_vpc.main.cidr_block]
  }

  egress {
    description     = "S3 via VPC endpoint"
    from_port       = 443
    to_port         = 443
    protocol        = "tcp"
    prefix_list_ids = [aws_vpc_endpoint.s3.prefix_list_id]
  }

  egress {
    description     = "DynamoDB via VPC endpoint"
    from_port       = 443
    to_port         = 443
    protocol        = "tcp"
    prefix_list_ids = [aws_vpc_endpoint.dynamodb.prefix_list_id]
  }

  tags = { Name = "xlrp-emr", project = "xlrp" }
}

# ECS — tasks need to reach MSK inside the VPC, DynamoDB over HTTPS, and
# the open internet (XRPL WebSocket on port 443, ECR image pulls).
resource "aws_security_group" "ecs" {
  name        = "xlrp-ecs"
  description = "ECS task egress"
  vpc_id      = aws_vpc.main.id

  egress {
    description = "Kafka plaintext"
    from_port   = 9092
    to_port     = 9092
    protocol    = "tcp"
    cidr_blocks = [aws_vpc.main.cidr_block]
  }

  egress {
    description = "HTTPS - XRPL WebSocket, ECR, DynamoDB, CloudWatch"
    from_port   = 443
    to_port     = 443
    protocol    = "tcp"
    cidr_blocks = ["0.0.0.0/0"]
  }

  tags = { Name = "xlrp-ecs", project = "xlrp" }
}
