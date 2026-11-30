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
}
variable "retention_days" {
  type    = number
  default = 30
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
}
