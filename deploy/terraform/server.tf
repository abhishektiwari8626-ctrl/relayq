data "aws_ssm_parameter" "image" {
  name = "/aws/service/ami-amazon-linux-latest/al2023-ami-kernel-default-arm64"
}

data "aws_caller_identity" "current" {}

locals {
  domain  = coalesce(var.domain, "${replace(aws_eip.server.public_ip, ".", "-")}.sslip.io")
  account = data.aws_caller_identity.current.account_id
}

resource "aws_eip" "server" {
  domain     = "vpc"
  tags       = { Name = "relayq" }
  depends_on = [aws_internet_gateway.main, aws_budgets_budget.monthly]
}

resource "aws_eip_association" "server" {
  instance_id   = aws_instance.server.id
  allocation_id = aws_eip.server.id
}

resource "aws_instance" "server" {
  ami                    = data.aws_ssm_parameter.image.insecure_value
  instance_type          = "t4g.micro"
  subnet_id              = aws_subnet.public.id
  vpc_security_group_ids = [aws_security_group.server.id]
  iam_instance_profile   = aws_iam_instance_profile.server.name
  # Until the fixed address is attached, setting up needs some way out.
  associate_public_ip_address = true

  metadata_options {
    http_tokens = "required" # IMDSv2
    # One hop ends at the server itself, so no container can ask for its credentials.
    http_put_response_hop_limit = 1
  }

  root_block_device {
    volume_type = "gp3"
    volume_size = 12
    encrypted   = true
  }

  user_data                   = file("${path.module}/setup.sh")
  user_data_replace_on_change = true

  tags       = { Name = "relayq" }
  depends_on = [aws_budgets_budget.monthly]

  # A newer Amazon Linux must not replace a running server by surprise.
  lifecycle { ignore_changes = [ami] }
}

resource "aws_iam_instance_profile" "server" {
  name_prefix = "relayq-server-"
  role        = aws_iam_role.server.name
}

resource "aws_iam_role" "server" {
  name_prefix = "relayq-server-"

  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect    = "Allow"
      Action    = "sts:AssumeRole"
      Principal = { Service = "ec2.amazonaws.com" }
    }]
  })
}

# Not AWS's own AmazonSSMManagedInstanceCore: that one can read every parameter of the
# account, not only ours.
resource "aws_iam_role_policy" "server" {
  name = "relayq"
  role = aws_iam_role.server.id

  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Sid    = "SessionManagerAndRunCommand"
        Effect = "Allow"
        Action = [
          "ssm:UpdateInstanceInformation",
          "ssmmessages:CreateControlChannel",
          "ssmmessages:CreateDataChannel",
          "ssmmessages:OpenControlChannel",
          "ssmmessages:OpenDataChannel",
          "ec2messages:AcknowledgeMessage",
          "ec2messages:DeleteMessage",
          "ec2messages:FailMessage",
          "ec2messages:GetEndpoint",
          "ec2messages:GetMessages",
          "ec2messages:SendReply",
        ]
        Resource = "*"
      },
      {
        Sid      = "OurSettings"
        Effect   = "Allow"
        Action   = "ssm:GetParameter"
        Resource = "arn:aws:ssm:${var.region}:${local.account}:parameter/relayq/*"
      },
      {
        Sid      = "LogInToRegistry"
        Effect   = "Allow"
        Action   = "ecr:GetAuthorizationToken"
        Resource = "*"
      },
      {
        Sid      = "PullOurImage"
        Effect   = "Allow"
        Action   = ["ecr:BatchGetImage", "ecr:GetDownloadUrlForLayer"]
        Resource = aws_ecr_repository.main.arn
      },
    ]
  })
}
