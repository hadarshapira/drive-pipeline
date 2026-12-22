# =============================================================================
# drive-pipeline: core settings and S3 storage
#
# Buckets (one per data-lake layer, so access and lifecycle can be set per layer):
#   raw       - landing zone for JSON Lines uploads (drives/date=YYYY-MM-DD/)
#   processed - Glue job output: validated Parquet and the quarantine
#   scripts   - Glue job scripts
# =============================================================================

terraform {
  required_version = ">= 1.15"

  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = ">= 6.23, < 7.0" # 6.23+ supports credentials from `aws login`
    }
    archive = {
      source  = "hashicorp/archive"
      version = "~> 2.7" # zips the Lambda code
    }
  }
}

provider "aws" {
  region  = var.aws_region
  profile = var.aws_profile # null = default credential chain (env vars, default profile, SSO, ...)

  # Applied to every resource this provider creates
  default_tags {
    tags = {
      Project   = "drive-pipeline"
      ManagedBy = "terraform"
    }
  }
}

# -----------------------------------------------------------------------------
# Shared values
# -----------------------------------------------------------------------------

data "aws_caller_identity" "current" {}
data "aws_region" "current" {}

locals {
  prefix = "drive-pipeline"
  # S3 bucket names are globally unique; the account id keeps ours distinct
  suffix               = data.aws_caller_identity.current.account_id
  region               = data.aws_region.current.region
  validate_script_path = "${path.module}/../jobs/validate_drives.py"
}

# -----------------------------------------------------------------------------
# S3 buckets
# force_destroy lets `terraform destroy` remove non-empty buckets.
# Acceptable for a sandbox; never enable it for production data.
# -----------------------------------------------------------------------------

resource "aws_s3_bucket" "raw" {
  bucket        = "${local.prefix}-raw-${local.suffix}"
  force_destroy = true
}

resource "aws_s3_bucket" "processed" {
  bucket        = "${local.prefix}-processed-${local.suffix}"
  force_destroy = true
}

resource "aws_s3_bucket" "scripts" {
  bucket        = "${local.prefix}-scripts-${local.suffix}"
  force_destroy = true
}

# -----------------------------------------------------------------------------
# Outputs
# -----------------------------------------------------------------------------

output "raw_bucket_name" {
  value = aws_s3_bucket.raw.bucket
}

output "processed_bucket_name" {
  value = aws_s3_bucket.processed.bucket
}

output "scripts_bucket_name" {
  value = aws_s3_bucket.scripts.bucket
}
