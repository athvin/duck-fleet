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
