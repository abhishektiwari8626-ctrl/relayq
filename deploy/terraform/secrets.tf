# Both secrets are made here, written to Parameter Store and never saved in the Terraform
# state: `ephemeral` values and arguments that end in _wo are not recorded anywhere.
# Raise a version number to replace that secret, then deploy again. Do the same if the server
# cannot log in to the database because an `apply` stopped between the two.

locals {
  database_password_version = 1
  api_key_version           = 1
}

ephemeral "random_password" "database" {
  length  = 40
  special = false # it becomes part of a URL
}

ephemeral "random_password" "api_key" {
  length  = 40
  special = false
}

resource "aws_ssm_parameter" "database_password" {
  name             = "/relayq/db-password"
  type             = "SecureString"
  value_wo         = ephemeral.random_password.database.result
  value_wo_version = local.database_password_version

  # Creating a database can fail. Nothing is stored before it has worked, because the next
  # `apply` makes another password.
  depends_on = [aws_db_instance.main]
}

resource "aws_ssm_parameter" "api_key" {
  name             = "/relayq/api-key"
  type             = "SecureString"
  value_wo         = ephemeral.random_password.api_key.result
  value_wo_version = local.api_key_version
}

resource "aws_ssm_parameter" "setting" {
  for_each = {
    db-host          = aws_db_instance.main.address
    domain           = local.domain
    public-dashboard = tostring(var.public_dashboard)
  }

  name  = "/relayq/${each.key}"
  type  = "String"
  value = each.value
}
