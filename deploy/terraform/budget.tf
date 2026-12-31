# Everything that costs money depends on this, so the warning exists first.
resource "aws_budgets_budget" "monthly" {
  name         = "relayq"
  budget_type  = "COST"
  limit_amount = tostring(var.budget_usd)
  limit_unit   = "USD"
  time_unit    = "MONTHLY"

  cost_types {
    # Free credits hide the cost until they run out. Warn about the real one.
    include_credit = false
    include_refund = false
  }

  dynamic "notification" {
    for_each = { ACTUAL = 50, FORECASTED = 100 }

    content {
      notification_type          = notification.key
      threshold                  = notification.value
      threshold_type             = "PERCENTAGE"
      comparison_operator        = "GREATER_THAN"
      subscriber_email_addresses = [var.budget_email]
    }
  }
}
