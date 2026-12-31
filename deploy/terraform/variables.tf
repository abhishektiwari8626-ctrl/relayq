variable "region" {
  type        = string
  default     = "us-east-1"
  description = "Where everything runs."
}

variable "budget_email" {
  type        = string
  description = "Gets a mail when the month becomes more expensive than expected."

  validation {
    condition     = can(regex("^[^@ ]+@[^@ ]+$", var.budget_email))
    error_message = "This must be an email address."
  }
}

variable "budget_usd" {
  type        = number
  default     = 30
  description = "Expected cost per month. AWS warns you above it, but does not stop anything."
}

variable "domain" {
  type        = string
  default     = null
  description = "Host name of the service. Its DNS A record must point to the output `address`. Without one, a free sslip.io name is used."
}

variable "public_dashboard" {
  type        = bool
  default     = true
  description = "Lets anyone see the dashboard without private details and without buttons."
}

variable "github_subject" {
  type        = string
  default     = "repo:abhishektiwari8626-ctrl@256985219/relayq@1518675849"
  description = <<-EOT
    How GitHub names this repository in its tokens. The numbers are ids that nobody can take
    over by reusing the name. Ask GitHub for it, because older repositories have none:
    gh api repos/OWNER/REPO/actions/oidc/customization/sub --jq .sub_claim_prefix
  EOT

  validation {
    condition     = can(regex("^repo:[^*?]+/[^*?]+$", var.github_subject))
    error_message = "This must name one repository, without wildcards."
  }
}

variable "create_github_provider" {
  type        = bool
  default     = true
  description = "Set this to false if the AWS account already trusts GitHub. It can do so only once."
}
