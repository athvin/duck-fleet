variable "waf_enabled" {
  type        = bool
  default     = false
  description = "Provision a regional web ACL for this account's DuckFleet ALB."
}

variable "waf_requests_per_five_minutes" {
  type        = number
  default     = 3000
  description = "Approximate request ceiling over five minutes per originating IP."
  validation {
    condition     = var.waf_requests_per_five_minutes >= 10 && var.waf_requests_per_five_minutes <= 2000000000 && floor(var.waf_requests_per_five_minutes) == var.waf_requests_per_five_minutes
    error_message = "Use a whole-number WAF request threshold from 10 to 2,000,000,000."
  }
}

resource "aws_wafv2_web_acl" "gateway" {
  count = var.waf_enabled ? 1 : 0
  name  = "duckfleet-gateway"
  scope = "REGIONAL"

  default_action {
    allow {}
  }
  rule {
    name     = "source-request-rate"
    priority = 0
    action {
      block {
        custom_response { response_code = 429 }
      }
    }
    statement {
      rate_based_statement {
        limit                 = var.waf_requests_per_five_minutes
        aggregate_key_type    = "IP"
        evaluation_window_sec = 300
      }
    }
    visibility_config {
      cloudwatch_metrics_enabled = true
      metric_name                = "DuckFleetSourceRequestRate"
      sampled_requests_enabled   = false
    }
  }
  rule {
    name     = "common-rules"
    priority = 1
    override_action {
      none {}
    }
    statement {
      managed_rule_group_statement {
        name        = "AWSManagedRulesCommonRuleSet"
        vendor_name = "AWS"
        # Large SQL statements and data imports are normal client traffic.
        rule_action_override {
          name = "SizeRestrictions_BODY"
          action_to_use {
            count {}
          }
        }
      }
    }
    visibility_config {
      cloudwatch_metrics_enabled = true
      metric_name                = "DuckFleetCommonRules"
      sampled_requests_enabled   = false
    }
  }
  visibility_config {
    cloudwatch_metrics_enabled = true
    metric_name                = "DuckFleetGateway"
    sampled_requests_enabled   = false
  }
}

output "waf_acl_arn" {
  value = one(aws_wafv2_web_acl.gateway[*].arn)
}
