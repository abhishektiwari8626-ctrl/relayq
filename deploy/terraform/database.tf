resource "aws_db_subnet_group" "main" {
  name_prefix = "relayq-"
  subnet_ids  = aws_subnet.private[*].id
}

resource "aws_db_parameter_group" "main" {
  name_prefix = "relayq-"
  family      = "postgres16"

  parameter {
    name  = "rds.force_ssl"
    value = "1"
  }

  # One forgotten transaction slows down the whole queue: see experiments/bloat.py.
  parameter {
    name  = "idle_in_transaction_session_timeout"
    value = "60000"
  }

  lifecycle { create_before_destroy = true }
}

resource "aws_db_instance" "main" {
  identifier_prefix    = "relayq-"
  engine               = "postgres"
  engine_version       = "16"
  instance_class       = "db.t4g.micro"
  parameter_group_name = aws_db_parameter_group.main.name

  allocated_storage = 20
  storage_type      = "gp3"
  storage_encrypted = true

  db_name             = "relayq"
  username            = "relayq"
  password_wo         = ephemeral.random_password.database.result
  password_wo_version = local.database_password_version

  db_subnet_group_name   = aws_db_subnet_group.main.name
  vpc_security_group_ids = [aws_security_group.database.id]
  publicly_accessible    = false

  # Accounts on the free plan may not keep more than one day.
  backup_retention_period = 1
  apply_immediately       = true

  # `terraform destroy` has to remove every cost. For real customers, turn both around.
  skip_final_snapshot = true
  deletion_protection = false

  depends_on = [aws_budgets_budget.monthly]
}
