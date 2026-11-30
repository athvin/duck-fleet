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

provider "aws" {
  region              = var.region
  allowed_account_ids = [var.account]
  default_tags {
    tags = { Project = "duckfleet", ManagedBy = "terraform" }
  }
}

module "resources" {
  source                        = "./resources"
  region                        = var.region
  account                       = var.account
  namespaces                    = var.namespaces
  retention_days                = var.retention_days
  waf_enabled                   = var.waf_enabled
  waf_requests_per_five_minutes = var.waf_requests_per_five_minutes
}

output "bucket" { value = module.resources.bucket }
output "prefixes" { value = module.resources.prefixes }
output "waf_acl_arn" { value = module.resources.waf_acl_arn }
