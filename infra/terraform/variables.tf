variable "env" {
  description = "Environment name: dev or prod. Each environment gets its own resources and catalog."
  type        = string
  validation {
    condition     = contains(["dev", "prod"], var.env)
    error_message = "env must be dev or prod."
  }
}

variable "subscription_id" {
  description = "Azure subscription id (or set ARM_SUBSCRIPTION_ID)."
  type        = string
  default     = null
}

variable "location" {
  description = "Azure region."
  type        = string
  default     = "uaenorth"
}

variable "name_prefix" {
  description = "Short prefix for resource names (lowercase letters and digits)."
  type        = string
  default     = "e1bank"
  validation {
    condition     = can(regex("^[a-z0-9]{3,10}$", var.name_prefix))
    error_message = "name_prefix must be 3-10 lowercase letters or digits."
  }
}

variable "databricks_account_id" {
  description = "Databricks account id (accounts.azuredatabricks.net)."
  type        = string
  default     = "00000000-0000-0000-0000-000000000000"
}

variable "budget_amount_usd" {
  description = "Monthly budget for the resource group; alerts fire at 100% actual and 90% forecasted."
  type        = number
  default     = 100
}

variable "budget_start_date" {
  description = "First day of the month the budget starts, RFC3339 (for example 2027-01-01T00:00:00Z)."
  type        = string
  default     = "2027-01-01T00:00:00Z"
}

variable "budget_contact_emails" {
  description = "Addresses that receive budget alerts."
  type        = list(string)
  default     = ["owner@example.com"]
}

variable "bronze_cool_after_days" {
  description = "Days after last modification before bronze blobs move to the cool tier."
  type        = number
  default     = 30
}

variable "github_repository" {
  description = "owner/repo allowed to deploy through GitHub OIDC."
  type        = string
  default     = "Sha-Hifzan-Razzakh/data-engineering"
}

variable "berka_regions" {
  description = "Berka regions; each gets an analysts_<region> group used by the row filters."
  type        = list(string)
  default = [
    "prague",
    "central_bohemia",
    "south_bohemia",
    "west_bohemia",
    "north_bohemia",
    "east_bohemia",
    "south_moravia",
    "north_moravia",
  ]
}

variable "extra_tags" {
  description = "Tags added to every resource on top of the common cost tags."
  type        = map(string)
  default     = {}
}
