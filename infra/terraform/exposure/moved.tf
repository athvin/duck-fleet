# Preserve resource identities in existing standalone operator state.
moved {
  from = aws_s3_bucket.logs
  to   = module.resources.aws_s3_bucket.logs
}

moved {
  from = aws_s3_bucket_public_access_block.logs
  to   = module.resources.aws_s3_bucket_public_access_block.logs
}

moved {
  from = aws_s3_bucket_ownership_controls.logs
  to   = module.resources.aws_s3_bucket_ownership_controls.logs
}

moved {
  from = aws_s3_bucket_server_side_encryption_configuration.logs
  to   = module.resources.aws_s3_bucket_server_side_encryption_configuration.logs
}

moved {
  from = aws_s3_bucket_policy.delivery
  to   = module.resources.aws_s3_bucket_policy.delivery
}

moved {
  from = aws_s3_bucket_lifecycle_configuration.logs
  to   = module.resources.aws_s3_bucket_lifecycle_configuration.logs
}

moved {
  from = aws_wafv2_web_acl.gateway
  to   = module.resources.aws_wafv2_web_acl.gateway
}
