# Set in terraform.tfvars (gitignored), e.g. alert_email = "you@example.com"
variable "alert_email" {
  description = "Email address that receives pipeline failure alerts (confirm the SNS subscription email)"
  type        = string
}
