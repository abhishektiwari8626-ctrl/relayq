resource "aws_ecr_repository" "main" {
  name                 = "relayq"
  image_tag_mutability = "IMMUTABLE" # a commit is always the same image
  force_delete         = true

  image_scanning_configuration { scan_on_push = true }
}

resource "aws_ecr_lifecycle_policy" "main" {
  repository = aws_ecr_repository.main.name

  policy = jsonencode({
    rules = [{
      rulePriority = 1
      description  = "Keep enough to go back, not enough to pay for"
      selection    = { tagStatus = "any", countType = "imageCountMoreThan", countNumber = 10 }
      action       = { type = "expire" }
    }]
  })
}

# The only command that GitHub may run on the server. Its only input is a commit.
resource "aws_ssm_document" "deploy" {
  name            = "relayq-deploy"
  document_type   = "Command"
  document_format = "JSON"

  content = jsonencode({
    schemaVersion = "2.2"
    description   = "Runs one commit of relayq"
    parameters = {
      commit = {
        type           = "String"
        description    = "The full commit id, which is also the image's tag"
        allowedPattern = "^[0-9a-f]{40}$"
      }
    }
    mainSteps = [{
      action = "aws:runShellScript"
      name   = "deploy"
      inputs = {
        timeoutSeconds = "600"
        runCommand = [
          "set -eu",
          "cloud-init status --wait || true",
          "export AWS_DEFAULT_REGION=${var.region}",
          "export IMAGE=${aws_ecr_repository.main.repository_url}:{{ commit }}",
          "aws ecr get-login-password | docker login --username AWS --password-stdin ${split("/", aws_ecr_repository.main.repository_url)[0]}",
          "docker pull --quiet $IMAGE",
          "files=$(docker create $IMAGE)",
          "docker cp $files:/app/deploy/. /opt/relayq/",
          "docker rm $files",
          "bash /opt/relayq/deploy.sh",
        ]
      }
    }]
  })
}

resource "aws_iam_openid_connect_provider" "github" {
  count          = var.create_github_provider ? 1 : 0
  url            = "https://token.actions.githubusercontent.com"
  client_id_list = ["sts.amazonaws.com"]
}

resource "aws_iam_role" "deploy" {
  name = "relayq-deploy"

  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect = "Allow"
      Action = "sts:AssumeRoleWithWebIdentity"
      Principal = {
        Federated = "arn:aws:iam::${local.account}:oidc-provider/token.actions.githubusercontent.com"
      }
      Condition = {
        StringEquals = {
          "token.actions.githubusercontent.com:aud" = "sts.amazonaws.com"
          # Only what has been merged. Pull requests carry another subject.
          "token.actions.githubusercontent.com:sub" = "${var.github_subject}:ref:refs/heads/main"
        }
      }
    }]
  })

  depends_on = [aws_iam_openid_connect_provider.github]
}

resource "aws_iam_role_policy" "deploy" {
  name = "relayq"
  role = aws_iam_role.deploy.id

  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Sid      = "LogInToRegistry"
        Effect   = "Allow"
        Action   = "ecr:GetAuthorizationToken"
        Resource = "*"
      },
      {
        Sid    = "PushOurImage"
        Effect = "Allow"
        Action = [
          "ecr:BatchCheckLayerAvailability",
          "ecr:BatchGetImage",
          "ecr:CompleteLayerUpload",
          "ecr:DescribeImages",
          "ecr:GetDownloadUrlForLayer",
          "ecr:InitiateLayerUpload",
          "ecr:PutImage",
          "ecr:UploadLayerPart",
        ]
        Resource = aws_ecr_repository.main.arn
      },
      {
        Sid      = "RunOnlyTheDeployCommand"
        Effect   = "Allow"
        Action   = "ssm:SendCommand"
        Resource = [aws_ssm_document.deploy.arn, aws_instance.server.arn]
      },
      {
        Sid      = "SeeHowItWent"
        Effect   = "Allow"
        Action   = "ssm:GetCommandInvocation"
        Resource = "*" # AWS cannot limit this one
      },
    ]
  })
}
