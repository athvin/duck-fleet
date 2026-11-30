mock_provider "aws" {}
run "logs_are_private_and_expire" {
  command = plan
  module { source = "./resources" }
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

run "waf_is_opt_in" {
  command = plan
  module { source = "./resources" }
  assert {
    condition     = length(aws_wafv2_web_acl.gateway) == 0
    error_message = "The standard exposure must not incur a WAF charge."
  }
}

run "regional_waf_rate_and_common_rules" {
  command = plan
  module { source = "./resources" }
  variables { waf_enabled = true }
  assert {
    condition     = aws_wafv2_web_acl.gateway[0].scope == "REGIONAL" && toset([for r in aws_wafv2_web_acl.gateway[0].rule : r.name]) == toset(["source-request-rate", "common-rules"]) && !one(aws_wafv2_web_acl.gateway[0].visibility_config).sampled_requests_enabled
    error_message = "Both rules must protect the regional ALB without sampling request headers."
  }
}


run "standalone_operator_outputs" {
  command = plan
  variables { namespaces = ["duckfleet-demo"] }
  assert {
    condition     = output.bucket == "duckfleet-alb-logs-797781631727-us-east-2" && output.prefixes == toset(["duckfleet-demo"]) && output.waf_acl_arn == null
    error_message = "Keep the operator root's output contract when it delegates to the resources module."
  }
}
