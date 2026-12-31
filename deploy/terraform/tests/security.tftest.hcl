# `terraform test` needs no AWS account and creates nothing: the provider is a stand-in.

mock_provider "aws" {
  mock_data "aws_availability_zones" {
    defaults = { names = ["a", "b"] }
  }
  mock_data "aws_caller_identity" {
    defaults = { account_id = "111122223333" }
  }
  mock_resource "aws_eip" {
    defaults = { public_ip = "203.0.113.7" }
  }
  mock_resource "aws_ecr_repository" {
    defaults = {
      arn            = "arn:aws:ecr:us-east-1:111122223333:repository/relayq"
      repository_url = "111122223333.dkr.ecr.us-east-1.amazonaws.com/relayq"
    }
  }
  mock_resource "aws_ssm_document" {
    defaults = { arn = "arn:aws:ssm:us-east-1:111122223333:document/relayq-deploy" }
  }
  mock_resource "aws_instance" {
    defaults = { arn = "arn:aws:ec2:us-east-1:111122223333:instance/i-0123456789abcdef0" }
  }
}

variables {
  budget_email = "owner@example.com"
}

run "server_and_database" {
  assert {
    condition     = keys(aws_vpc_security_group_ingress_rule.web) == ["443", "80"]
    error_message = "Only web traffic may come in from the internet, above all no SSH."
  }
  assert {
    condition     = aws_vpc_security_group_egress_rule.https.from_port == 443 && aws_vpc_security_group_egress_rule.https.to_port == 443
    error_message = "Webhooks may only go to port 443."
  }
  assert {
    condition     = aws_vpc_security_group_ingress_rule.database.referenced_security_group_id == aws_security_group.server.id && aws_vpc_security_group_ingress_rule.database.cidr_ipv4 == null
    error_message = "Only the server may reach the database."
  }
  assert {
    condition     = !aws_db_instance.main.publicly_accessible && aws_db_instance.main.storage_encrypted
    error_message = "The database must be private and encrypted."
  }
  assert {
    condition     = aws_instance.server.metadata_options[0].http_tokens == "required" && aws_instance.server.metadata_options[0].http_put_response_hop_limit == 1
    error_message = "IMDSv2 is required, and containers must not reach it."
  }
  assert {
    condition     = { for p in aws_db_parameter_group.main.parameter : p.name => p.value }["idle_in_transaction_session_timeout"] == "60000"
    error_message = "A forgotten transaction must not stay open: it slows down the whole queue."
  }
  assert {
    condition     = output.url == "https://203-0-113-7.sslip.io"
    error_message = "Without a domain the address has to make up its own."
  }
}

run "who_may_deploy" {
  assert {
    condition = jsondecode(aws_iam_role.deploy.assume_role_policy).Statement[0].Condition == {
      StringEquals = {
        "token.actions.githubusercontent.com:aud" = "sts.amazonaws.com"
        "token.actions.githubusercontent.com:sub" = "repo:abhishektiwari8626-ctrl@256985219/relayq@1518675849:ref:refs/heads/main"
      }
    }
    error_message = "Only the main branch of this repository may deploy."
  }
  assert {
    condition = [
      for s in jsondecode(aws_iam_role_policy.deploy.policy).Statement : s.Resource if s.Action == "ssm:SendCommand"
    ] == [[aws_ssm_document.deploy.arn, aws_instance.server.arn]]
    error_message = "A deploy may run one command on one server."
  }
  assert {
    condition     = !can(regex(jsondecode(aws_ssm_document.deploy.content).parameters.commit.allowedPattern, "main; curl evil"))
    error_message = "The input of the deploy command must not be able to contain commands."
  }
  assert {
    condition = alltrue([
      for s in jsondecode(aws_iam_role_policy.server.policy).Statement :
      s.Resource != "*" || !strcontains(jsonencode(s.Action), "GetParameter")
    ])
    error_message = "The server may read its own parameters only."
  }
}

run "refuses_a_wildcard_repository" {
  command = plan
  variables { github_subject = "repo:abhishektiwari8626-ctrl/*" }
  expect_failures = [var.github_subject]
}
