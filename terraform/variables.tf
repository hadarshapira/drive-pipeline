# =============================================================================
# Input variables. Set them in terraform.tfvars (gitignored); see
# terraform.tfvars.example.
# =============================================================================

variable "alert_email" {
  description = "Email address for pipeline alerts. AWS sends a confirmation link; alerts arrive only after it is confirmed."
  type        = string

  validation {
    condition     = can(regex("^[^@\\s]+@[^@\\s]+\\.[^@\\s]+$", var.alert_email))
    error_message = "alert_email must be a valid email address."
  }
}

variable "aws_region" {
  description = "AWS region for every resource. Glue 5.0 and Athena must be available there."
  type        = string
  default     = "eu-north-1"
}

variable "aws_profile" {
  description = "Named AWS CLI profile to use. null uses the default credential chain (AWS_PROFILE, env vars, default profile)."
  type        = string
  default     = null
}
