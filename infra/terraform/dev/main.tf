terraform {
  required_version = ">= 1.11, < 2.0"
  required_providers {
    aws = { source = "hashicorp/aws", version = "~> 6.0" }
  }
  # Partial configuration: the bucket, key and region come from
  # scripts/aws/target.env by way of -backend-config, so the state location is named
  # in the same one place as the rest of the deploy target. Terraform backends cannot
  # read variables, which is why this is supplied at init rather than declared here.
  backend "s3" {
    encrypt              = true
    use_lockfile         = true
    workspace_key_prefix = "duckfleet/workspaces"
  }
}

provider "aws" {
  region              = "us-east-2"
  allowed_account_ids = ["797781631727"]
  default_tags {
    tags = { Project = "duckfleet", Environment = "dev", ManagedBy = "terraform" }
  }
}

locals {
  namespace = "duckfleet-dev"
  bucket    = "duckfleet-dev-797781631727-us-east-2"
}

resource "aws_s3_bucket" "lake" {
  bucket        = local.bucket
  force_destroy = false
  lifecycle { prevent_destroy = true }
}
resource "aws_s3_bucket_public_access_block" "lake" {
  bucket                  = aws_s3_bucket.lake.id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}
resource "aws_s3_bucket_ownership_controls" "lake" {
  bucket = aws_s3_bucket.lake.id
  rule { object_ownership = "BucketOwnerEnforced" }
}
resource "aws_s3_bucket_server_side_encryption_configuration" "lake" {
  bucket = aws_s3_bucket.lake.id
  rule {
    apply_server_side_encryption_by_default { sse_algorithm = "AES256" }
  }
}
resource "aws_s3_bucket_versioning" "lake" {
  bucket = aws_s3_bucket.lake.id
  versioning_configuration { status = "Enabled" }
}
resource "aws_s3_bucket_policy" "lake" {
  bucket = aws_s3_bucket.lake.id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Sid       = "RequireTLS", Effect = "Deny", Principal = "*", Action = "s3:*"
      Resource  = [aws_s3_bucket.lake.arn, "${aws_s3_bucket.lake.arn}/*"]
      Condition = { Bool = { "aws:SecureTransport" = "false" } }
    }]
  })
}
resource "aws_s3_bucket_lifecycle_configuration" "lake" {
  bucket = aws_s3_bucket.lake.id
  rule {
    id     = "abandoned-multipart"
    status = "Enabled"
    filter { prefix = "" }
    abort_incomplete_multipart_upload { days_after_initiation = 1 }
    # No lake object expiration: DuckLake owns file/snapshot cleanup.
  }
  # Secondary leak guard only. API TTL is enforced by PostgreSQL immediately;
  # versioned S3 deletes retain old versions until this separate bounded policy.
  rule {
    id     = "expired-result-artifacts"
    status = "Enabled"
    filter { prefix = "results/" }
    expiration { days = 2 }
    noncurrent_version_expiration { noncurrent_days = 2 }
  }
  rule {
    id     = "expired-result-delete-markers"
    status = "Enabled"
    filter { prefix = "results/" }
    expiration { expired_object_delete_marker = true }
  }
}
resource "aws_ecr_repository" "images" {
  for_each             = toset(["worker", "dbt"])
  name                 = "duckfleet-dev/${each.key}"
  image_tag_mutability = "IMMUTABLE"
  force_delete         = false
  image_scanning_configuration { scan_on_push = true }
  encryption_configuration { encryption_type = "AES256" }
}
# Without a policy every CI build stays forever: ~760 manifests each by 2026-12-05,
# growing ~30 a day. Expiry keys on the last PULL, not the push, because the demo
# runs a pinned digest for weeks. EKS Auto Mode replaces a node at least every 21
# days and each new node pulls the image, so a running release is re-pulled inside
# the 30-day window. A release left suspended for longer than 30 days must be
# re-published before it is resumed. ECR never expires a platform image while an
# index that references it remains, so a multi-arch release is removed whole.
resource "aws_ecr_lifecycle_policy" "images" {
  for_each   = aws_ecr_repository.images
  repository = each.value.name
  policy = jsonencode({
    rules = [{
      rulePriority = 1
      description  = "Expire images not pulled in 30 days"
      selection = {
        tagStatus   = "any"
        countType   = "sinceImagePulled"
        countUnit   = "days"
        countNumber = 30
      }
      action = { type = "expire" }
    }]
  })
}
output "namespace" { value = local.namespace }
output "bucket" { value = aws_s3_bucket.lake.id }
output "image_repositories" { value = { for name, repo in aws_ecr_repository.images : name => repo.repository_url } }
output "worker_role_arn" { value = "arn:aws:iam::797781631727:role/duckfleet-dev-worker" }
output "reader_role_arn" { value = "arn:aws:iam::797781631727:role/duckfleet-dev-reader" }
