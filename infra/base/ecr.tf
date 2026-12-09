# One ECR repository shared by all three services (producer, validator, alerter).
# Each service runs the same image with a different command in the task definition.

resource "aws_ecr_repository" "services" {
  name         = "xlrp-services"
  force_delete = false

  # Once a tag is pushed (e.g. :abc123), it can never be overwritten by a
  # different image. Without this, two ECS tasks running the same tag could
  # silently be running different code.
  image_tag_mutability = "IMMUTABLE"

  # After every push, ECR scans the image for known vulnerabilities and shows
  # the results in the console. The push still succeeds — this is visibility,
  # not enforcement.
  image_scanning_configuration {
    scan_on_push = true
  }

  lifecycle {
    prevent_destroy = true
  }

  tags = {
    project = "xlrp"
  }
}

# ECR charges per GB stored. Without this policy, every pushed image stays
# forever. This rule runs automatically after every push: if there are more
# than 10 images, delete the oldest ones until 10 remain.
resource "aws_ecr_lifecycle_policy" "services" {
  repository = aws_ecr_repository.services.name

  policy = jsonencode({
    rules = [{
      rulePriority = 1
      description  = "Keep last 10 images"
      selection = {
        tagStatus   = "any"
        countType   = "imageCountMoreThan"
        countNumber = 10
      }
      action = {
        type = "expire"
      }
    }]
  })
}
