mock_provider "aws" {}
run "logs_are_private_and_expire" {
  command = plan
  assert {
    condition     = !aws_s3_bucket.logs.force_destroy && aws_s3_bucket_public_access_block.logs.block_public_policy && aws_s3_bucket_public_access_block.logs.restrict_public_buckets
    error_message = "Retain the non-public log bucket independently of the lake."
  }
  assert {
    condition = jsondecode(aws_s3_bucket_policy.delivery.policy).Statement[0] == {
      Sid       = "ALBAccessLogDelivery"
      Effect    = "Allow"
      Principal = { Service = "logdelivery.elasticloadbalancing.amazonaws.com" }
      Action    = "s3:PutObject"
      Resource  = ["arn:aws:s3:::duckfleet-alb-logs-797781631727-us-east-2/duckfleet-dev/AWSLogs/797781631727/*"]
    }
    error_message = "Allow only delivery writes in the configured namespace and ALB account."
  }
  assert {
    condition     = one(one(aws_s3_bucket_lifecycle_configuration.logs.rule).expiration).days == 30
    error_message = "Bound access-log retention."
  }
}
