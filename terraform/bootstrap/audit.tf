# Independent of any environment.
# Recording itself is switched on by envs/*/config.tf.

resource "aws_s3_bucket" "audit" {
  bucket = "${var.project}-audit-${local.account_id}"

  lifecycle {
    prevent_destroy = true
  }
}

resource "aws_s3_bucket_public_access_block" "audit" {
  bucket                  = aws_s3_bucket.audit.id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

resource "aws_s3_bucket_ownership_controls" "audit" {
  bucket = aws_s3_bucket.audit.id

  rule {
    object_ownership = "BucketOwnerEnforced"
  }
}

resource "aws_s3_bucket_versioning" "audit" {
  bucket = aws_s3_bucket.audit.id

  versioning_configuration {
    status = "Enabled"
  }
}

resource "aws_s3_bucket_server_side_encryption_configuration" "audit" {
  bucket = aws_s3_bucket.audit.id

  rule {
    apply_server_side_encryption_by_default {
      sse_algorithm     = "aws:kms"
      kms_master_key_id = aws_kms_key.account.arn
    }

    bucket_key_enabled = true
  }
}

resource "aws_s3_bucket_lifecycle_configuration" "audit" {
  bucket = aws_s3_bucket.audit.id

  rule {
    id     = "retain-one-year"
    status = "Enabled"

    filter {}

    expiration {
      days = var.audit_log_retention_days
    }

    noncurrent_version_expiration {
      noncurrent_days = 30
    }
  }
}

data "aws_iam_policy_document" "audit_bucket" {

  # Deny unencrypted transport
  statement {
    sid     = "DenyInsecureTransport"
    effect  = "Deny"
    actions = ["s3:*"]

    resources = [
      aws_s3_bucket.audit.arn,
      "${aws_s3_bucket.audit.arn}/*"
    ]

    principals {
      type        = "*"
      identifiers = ["*"]
    }

    condition {
      test     = "Bool"
      variable = "aws:SecureTransport"
      values   = ["false"]
    }
  }

  # Allow CloudTrail and AWS Config to check the audit bucket.
  # Access is restricted to the current AWS account.
  statement {
    sid = "AuditServicesCheckBucket"

    actions = [
      "s3:GetBucketAcl",
      "s3:ListBucket"
    ]

    resources = [
      aws_s3_bucket.audit.arn
    ]

    principals {
      type = "Service"

      identifiers = [
        "cloudtrail.amazonaws.com",
        "config.amazonaws.com"
      ]
    }

    condition {
      test     = "StringEquals"
      variable = "aws:SourceAccount"
      values   = [local.account_id]
    }
  }

  # Allow audit services to write logs under their designated prefixes.
  statement {
    sid     = "AuditServicesWrite"
    actions = ["s3:PutObject"]

    resources = [
      "${aws_s3_bucket.audit.arn}/cloudtrail/AWSLogs/${local.account_id}/*",
      "${aws_s3_bucket.audit.arn}/config/AWSLogs/${local.account_id}/*"
    ]

    principals {
      type = "Service"

      identifiers = [
        "cloudtrail.amazonaws.com",
        "config.amazonaws.com"
      ]
    }

    condition {
      test     = "StringEquals"
      variable = "aws:SourceAccount"
      values   = [local.account_id]
    }
  }
}

resource "aws_s3_bucket_policy" "audit" {
  bucket = aws_s3_bucket.audit.id
  policy = data.aws_iam_policy_document.audit_bucket.json

  depends_on = [
    aws_s3_bucket_public_access_block.audit
  ]
}

resource "aws_cloudtrail" "account" {
  name           = "${var.project}-account"
  s3_bucket_name = aws_s3_bucket.audit.id
  s3_key_prefix  = "cloudtrail"

  # CloudTrail Logging Configuration
  is_multi_region_trail         = true
  include_global_service_events = true
  enable_log_file_validation    = true

  # KMS Encryption
  kms_key_id = aws_kms_key.account.arn

  depends_on = [
    aws_s3_bucket_policy.audit
  ]
}

resource "aws_accessanalyzer_analyzer" "account" {
  analyzer_name = "${var.project}-account"
  type          = "ACCOUNT"
}

resource "aws_sns_topic" "security_alerts" {
  name              = "${var.project}-security-alerts"
  kms_master_key_id = aws_kms_key.account.arn
}

data "aws_iam_policy_document" "security_alerts" {
  statement {
    sid     = "EventBridgePublish"
    actions = ["sns:Publish"]

    resources = [
      aws_sns_topic.security_alerts.arn
    ]

    principals {
      type        = "Service"
      identifiers = ["events.amazonaws.com"]
    }

    condition {
      test     = "ArnEquals"
      variable = "aws:SourceArn"

      values = [
        aws_cloudwatch_event_rule.guardduty_high.arn
      ]
    }
  }
}

resource "aws_sns_topic_policy" "security_alerts" {
  arn    = aws_sns_topic.security_alerts.arn
  policy = data.aws_iam_policy_document.security_alerts.json
}

resource "aws_sns_topic_subscription" "security_alerts" {
  for_each = toset(var.budget_alert_emails)

  topic_arn = aws_sns_topic.security_alerts.arn
  protocol  = "email"
  endpoint  = each.value
}

resource "aws_cloudwatch_event_rule" "guardduty_high" {
  name        = "${var.project}-guardduty-high"
  description = "GuardDuty findings with severity 7 or higher"

  event_pattern = jsonencode({
    source        = ["aws.guardduty"]
    "detail-type" = ["GuardDuty Finding"]

    detail = {
      severity = [
        {
          numeric = [">=", 7]
        }
      ]
    }
  })
}

resource "aws_cloudwatch_event_target" "guardduty_high" {
  rule = aws_cloudwatch_event_rule.guardduty_high.name
  arn  = aws_sns_topic.security_alerts.arn
}

# One recorder and delivery channel per region.
# Adopt the account's existing default recorder and delivery channel.

import {
  to = aws_config_configuration_recorder.default
  id = "default"
}

import {
  to = aws_config_delivery_channel.default
  id = "default"
}

resource "aws_config_configuration_recorder" "default" {
  name     = "default"
  role_arn = "arn:aws:iam::${local.account_id}:role/aws-service-role/config.amazonaws.com/AWSServiceRoleForConfig"

  recording_group {
    all_supported                 = false
    include_global_resource_types = false
    resource_types                = var.config_resource_types
  }
}

resource "aws_config_delivery_channel" "default" {
  name           = "default"
  s3_bucket_name = aws_s3_bucket.audit.id
  s3_key_prefix  = "config"
  s3_kms_key_arn = aws_kms_key.account.arn

  depends_on = [
    aws_config_configuration_recorder.default,
    aws_s3_bucket_policy.audit
  ]
}
