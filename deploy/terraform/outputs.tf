output "url" {
  description = "Where the service answers after the first deploy."
  value       = "https://${local.domain}"
}

output "address" {
  description = "Point the DNS A record of your own domain here."
  value       = aws_eip.server.public_ip
}

output "github_variables" {
  description = "Set these as repository variables on GitHub. None of them is a secret."
  value = {
    AWS_REGION      = var.region
    AWS_DEPLOY_ROLE = aws_iam_role.deploy.arn
    AWS_REPOSITORY  = aws_ecr_repository.main.repository_url
    AWS_INSTANCE    = aws_instance.server.id
  }
}

output "read_api_key" {
  description = "Prints the API key."
  value       = "aws ssm get-parameter --region ${var.region} --name /relayq/api-key --with-decryption --query Parameter.Value --output text"
}
