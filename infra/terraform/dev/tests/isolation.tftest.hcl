mock_provider "aws" {}
run "isolated_dev_resources" {
  command = plan
  assert {
    condition     = aws_s3_bucket.lake.bucket == "duckfleet-dev-797781631727-us-east-2" && !aws_s3_bucket.lake.force_destroy
    error_message = "DuckFleet must own its bucket and retain its data."
  }
  assert {
    condition     = toset([for repo in aws_ecr_repository.images : repo.name]) == toset(["duckfleet-dev/worker", "duckfleet-dev/dbt"])
    error_message = "Only the two DuckFleet repositories are owned here."
  }
  assert {
    condition     = alltrue([for repo in aws_ecr_repository.images : repo.image_tag_mutability == "IMMUTABLE" && !repo.force_delete])
    error_message = "Published revisions must be immutable, and a repository never deleted with its images."
  }
  assert {
    condition = alltrue([for name, policy in aws_ecr_lifecycle_policy.images : [for rule in jsondecode(policy.policy).rules :
      rule.selection.countType == "sinceImagePulled" && rule.selection.countNumber >= 30
    ] == [true]])
    error_message = "Expire only on last pull, after at least 30 days: a running release is re-pulled at most every 21 days, when Auto Mode replaces its node."
  }
}
