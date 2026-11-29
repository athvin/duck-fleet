# Operator-owned logging resources for the public boundary on a shared or
# dedicated cluster. The namespace deploy role has no access to the logs.
terraform {
  required_version = ">= 1.11, < 2.0"
  required_providers {
    aws = { source = "hashicorp/aws", version = "~> 6.0" }
  }
  backend "s3" {
    encrypt      = true
    use_lockfile = true
  }
}

variable "region" {
  type    = string
  default = "us-east-2"
}
variable "account" {
  type    = string
  default = "797781631727"
}
variable "namespaces" {
  type    = set(string)
  default = ["duckfleet-dev"]
  validation {
    condition     = length(var.namespaces) > 0 && alltrue([for ns in var.namespaces : can(regex("^[a-z0-9]([-a-z0-9]*[a-z0-9])?$", ns)) && length(ns) <= 63])
    error_message = "List the Kubernetes namespaces whose gateways this boundary exposes."
  }
}
variable "retention_days" {
  type    = number
  default = 30
  validation {
    condition     = var.retention_days >= 1 && floor(var.retention_days) == var.retention_days
    error_message = "Retention must be a positive number of whole days."
  }
}

provider "aws" {
  region              = var.region
  allowed_account_ids = [var.account]
  default_tags {
    tags = { Project = "duckfleet", ManagedBy = "terraform" }
  }
}

locals {
  bucket = "duckfleet-alb-logs-${var.account}-${var.region}"
}

resource "aws_s3_bucket" "logs" {
  bucket        = local.bucket
  force_destroy = false
}
resource "aws_s3_bucket_public_access_block" "logs" {
  bucket                  = aws_s3_bucket.logs.id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}
resource "aws_s3_bucket_ownership_controls" "logs" {
  bucket = aws_s3_bucket.logs.id
  rule { object_ownership = "BucketOwnerEnforced" }
}
resource "aws_s3_bucket_server_side_encryption_configuration" "logs" {
  bucket = aws_s3_bucket.logs.id
  rule {
    apply_server_side_encryption_by_default { sse_algorithm = "AES256" }
  }
}
resource "aws_s3_bucket_policy" "delivery" {
  bucket = aws_s3_bucket.logs.id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Sid       = "ALBAccessLogDelivery"
      Effect    = "Allow"
      Principal = { Service = "logdelivery.elasticloadbalancing.amazonaws.com" }
      Action    = "s3:PutObject"
      Resource  = [for ns in sort(tolist(var.namespaces)) : "arn:aws:s3:::${local.bucket}/${ns}/AWSLogs/${var.account}/*"]
    }]
  })
  depends_on = [aws_s3_bucket_public_access_block.logs]
}
resource "aws_s3_bucket_lifecycle_configuration" "logs" {
  bucket = aws_s3_bucket.logs.id
  rule {
    id     = "expire-alb-access-logs"
    status = "Enabled"
    filter {}
    expiration { days = var.retention_days }
  }
}
output "bucket" { value = local.bucket }
output "prefixes" { value = var.namespaces }
