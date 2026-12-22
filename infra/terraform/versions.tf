terraform {
  required_version = ">= 1.6.0"

  required_providers {
    azurerm = {
      source  = "hashicorp/azurerm"
      version = "~> 4.70" # rbac_authorization_enabled on azurerm_key_vault
    }
    azuread = {
      source  = "hashicorp/azuread"
      version = "~> 3.0"
    }
    databricks = {
      source  = "databricks/databricks"
      version = "~> 1.100"
    }
    random = {
      source  = "hashicorp/random"
      version = "~> 3.6"
    }
  }
}

provider "azurerm" {
  features {
    key_vault {
      purge_soft_delete_on_destroy = false
    }
  }
  subscription_id = var.subscription_id
}

provider "azuread" {}

# Workspace-level provider: catalog, schemas, storage credential, external locations, grants.
provider "databricks" {
  host = "https://${azurerm_databricks_workspace.this.workspace_url}"
}

# Account-level provider: account groups (Unity Catalog grants need account groups)
# and their assignment to the workspace.
provider "databricks" {
  alias      = "account"
  host       = "https://accounts.azuredatabricks.net"
  account_id = var.databricks_account_id
}
