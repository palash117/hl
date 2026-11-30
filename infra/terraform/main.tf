# Data tier for one home region. Snippet, not a full stack: networking, KMS
# keys and IAM are referenced by variable. No credentials in this file:
# passwords come from AWS Secrets Manager (manage_master_user_password).

terraform {
  required_version = ">= 1.6"
  required_providers {
    aws = { source = "hashicorp/aws", version = "~> 5.60" }
  }
}

variable "region"             { type = string }
variable "vpc_id"             { type = string }
variable "private_subnet_ids" { type = list(string) } # one per AZ, 3 AZs
variable "kms_key_arn"        { type = string }
variable "dr_region"          { type = string }       # backup copies for region loss (RPO ~5 min)

locals { tags = { system = "flash-sale", tier = "data" } }

# --- Redis: three isolated clusters (bulkheads), cluster mode, Multi-AZ ----
resource "aws_elasticache_subnet_group" "this" {
  name       = "flashsale"
  subnet_ids = var.private_subnet_ids
}

resource "aws_elasticache_replication_group" "redis" {
  for_each = {
    inventory = { shards = 16, node = "cache.r7g.xlarge" } # seat holds; ~200 sections spread over 16 shards
    waitroom  = { shards = 8,  node = "cache.r7g.large"  } # 10M-entry ZSETs, admission tokens
    counters  = { shards = 2,  node = "cache.r7g.large"  } # live analytics counters
  }
  replication_group_id       = "flashsale-${each.key}"
  description                = "flash sale ${each.key}"
  engine                     = "redis"
  engine_version             = "7.1"
  node_type                  = each.value.node
  num_node_groups            = each.value.shards
  replicas_per_node_group    = 2          # one replica in each other AZ
  automatic_failover_enabled = true
  multi_az_enabled           = true
  subnet_group_name          = aws_elasticache_subnet_group.this.name
  at_rest_encryption_enabled = true
  transit_encryption_enabled = true
  kms_key_id                 = var.kms_key_arn
  parameter_group_name       = "default.redis7.cluster.on"
  snapshot_retention_limit   = 1
  tags                       = local.tags
}

# --- Aurora PostgreSQL: orders, payments, outbox -----------------------------
resource "aws_rds_cluster" "orders" {
  cluster_identifier          = "flashsale-orders"
  engine                      = "aurora-postgresql"
  engine_version              = "16.4"
  database_name               = "orders"
  master_username             = "orders_admin"
  manage_master_user_password = true       # stored and rotated in Secrets Manager
  storage_encrypted           = true
  kms_key_id                  = var.kms_key_arn
  backup_retention_period     = 14
  deletion_protection         = true
  db_subnet_group_name        = aws_db_subnet_group.orders.name
  tags                        = local.tags
}

resource "aws_db_subnet_group" "orders" {
  name       = "flashsale-orders"
  subnet_ids = var.private_subnet_ids
}

resource "aws_rds_cluster_instance" "orders" {
  count                = 3                 # writer + 2 readers, one per AZ
  identifier           = "flashsale-orders-${count.index}"
  cluster_identifier   = aws_rds_cluster.orders.id
  instance_class       = "db.r7g.4xlarge"
  engine               = aws_rds_cluster.orders.engine
  promotion_tier       = count.index
  performance_insights_enabled = true
}

# Cross-region automated backup copies: region-loss recovery (RPO ~5 min via PITR).
resource "aws_backup_plan" "orders_dr" {
  name = "flashsale-orders-dr"
  rule {
    rule_name         = "continuous-with-copy"
    target_vault_name = "flashsale-primary"
    schedule          = "cron(0 * * * ? *)"
    enable_continuous_backup = true
    copy_action { destination_vault_arn = "arn:aws:backup:${var.dr_region}:ACCOUNT_ID:backup-vault:flashsale-dr" }
  }
}

# --- MSK (Kafka): orders.v1 ------------------------------------------------
resource "aws_msk_cluster" "orders" {
  cluster_name           = "flashsale-orders"
  kafka_version          = "3.7.x"
  number_of_broker_nodes = 3               # one per AZ
  broker_node_group_info {
    instance_type   = "kafka.m7g.xlarge"
    client_subnets  = var.private_subnet_ids
    security_groups = []
    storage_info {
      ebs_storage_info { volume_size = 1000 }
    }
  }
  encryption_info {
    encryption_at_rest_kms_key_arn = var.kms_key_arn
    encryption_in_transit { client_broker = "TLS" }
  }
  client_authentication {
    sasl { iam = true }                    # IAM auth: no shared passwords
  }
  configuration_info {
    arn      = aws_msk_configuration.orders.arn
    revision = aws_msk_configuration.orders.latest_revision
  }
  tags = local.tags
}

resource "aws_msk_configuration" "orders" {
  name           = "flashsale-orders"
  kafka_versions = ["3.7.x"]
  server_properties = <<-PROPS
    default.replication.factor=3
    min.insync.replicas=2
    unclean.leader.election.enable=false
    num.partitions=96
    log.retention.hours=168
  PROPS
}
