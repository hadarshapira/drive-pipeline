# ---------------------------------------------------------------
# 1. Terraform settings: which version and which providers we need
# ---------------------------------------------------------------
terraform {
  required_version = ">= 1.15"

  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = ">= 6.23, < 7.0" # 6.23+ understands "aws login" credentials
    }
  }
}

# ---------------------------------------------------------------
# 2. Provider: how Terraform talks to AWS
# ---------------------------------------------------------------
provider "aws" {
  region  = "eu-north-1"
  profile = "drive-pipeline"

  # Every resource we create gets these tags automatically
  default_tags {
    tags = {
      Project   = "drive-pipeline"
      ManagedBy = "terraform"
    }
  }
}

# ---------------------------------------------------------------
# 3. Data source: READ information (creates nothing)
# ---------------------------------------------------------------
data "aws_caller_identity" "current" {}

# ---------------------------------------------------------------
# 4. Resource: CREATE something - the bucket for raw drive files
# ---------------------------------------------------------------
resource "aws_s3_bucket" "raw" {
  # Bucket names are global across ALL of AWS, so we add the account id
  bucket = "drive-pipeline-raw-${data.aws_caller_identity.current.account_id}"

  # Lets "terraform destroy" delete the bucket even if it has files.
  # Fine for a learning project, NOT for production data.
  force_destroy = true
}

# ---------------------------------------------------------------
# 5. Output: print a value after "terraform apply"
# ---------------------------------------------------------------
output "raw_bucket_name" {
  value = aws_s3_bucket.raw.bucket
}
