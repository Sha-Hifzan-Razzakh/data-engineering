data "azurerm_client_config" "current" {}

resource "random_string" "suffix" {
  length  = 5
  upper   = false
  special = false
}

locals {
  base = "${var.name_prefix}-${var.env}"

  # Cost attribution: every resource carries these tags (D16).
  tags = merge(
    {
      project     = "data-engineering"
      epic        = "e1-uae-bank"
      env         = var.env
      cost_center = "e1-bank-platform"
      managed_by  = "terraform"
    },
    var.extra_tags,
  )

  # Medallion containers plus landing, backup and the catalog's managed storage root.
  containers = toset(["landing", "bronze", "silver", "gold", "backup", "catalog"])
}

resource "azurerm_resource_group" "this" {
  name     = "${local.base}-rg"
  location = var.location
  tags     = local.tags
}

# --- Storage: ADLS Gen2 -------------------------------------------------------

resource "azurerm_storage_account" "lake" {
  name                              = substr("${var.name_prefix}${var.env}lake${random_string.suffix.result}", 0, 24)
  resource_group_name               = azurerm_resource_group.this.name
  location                          = azurerm_resource_group.this.location
  account_kind                      = "StorageV2"
  account_tier                      = "Standard"
  account_replication_type          = var.env == "prod" ? "ZRS" : "LRS"
  is_hns_enabled                    = true
  min_tls_version                   = "TLS1_2"
  allow_nested_items_to_be_public   = false
  infrastructure_encryption_enabled = true

  blob_properties {
    delete_retention_policy {
      days = 7
    }
    container_delete_retention_policy {
      days = 7
    }
  }

  tags = local.tags
}

resource "azurerm_storage_container" "lake" {
  for_each              = local.containers
  name                  = each.key
  storage_account_id    = azurerm_storage_account.lake.id
  container_access_type = "private"
}

# Storage tiering (D16): raw bronze files move to the cool tier after N days.
resource "azurerm_storage_management_policy" "lake" {
  storage_account_id = azurerm_storage_account.lake.id

  rule {
    name    = "bronze-to-cool"
    enabled = true
    filters {
      prefix_match = ["bronze/"]
      blob_types   = ["blockBlob"]
    }
    actions {
      base_blob {
        tier_to_cool_after_days_since_modification_greater_than = var.bronze_cool_after_days
      }
    }
  }

  rule {
    name    = "landing-cleanup"
    enabled = true
    filters {
      prefix_match = ["landing/"]
      blob_types   = ["blockBlob"]
    }
    actions {
      base_blob {
        delete_after_days_since_modification_greater_than = 90
      }
    }
  }
}

# --- Secrets: Key Vault with RBAC ----------------------------------------------

resource "azurerm_key_vault" "this" {
  name                       = substr("${var.name_prefix}${var.env}kv${random_string.suffix.result}", 0, 24)
  resource_group_name        = azurerm_resource_group.this.name
  location                   = azurerm_resource_group.this.location
  tenant_id                  = data.azurerm_client_config.current.tenant_id
  sku_name                   = "standard"
  rbac_authorization_enabled = true
  purge_protection_enabled   = var.env == "prod"
  soft_delete_retention_days = 7
  tags                       = local.tags
}

# The identity running Terraform manages secrets (for example the hashing salt in P6).
resource "azurerm_role_assignment" "kv_admin_deployer" {
  scope                = azurerm_key_vault.this.id
  role_definition_name = "Key Vault Secrets Officer"
  principal_id         = data.azurerm_client_config.current.object_id
}

# --- Cost guard ----------------------------------------------------------------

resource "azurerm_consumption_budget_resource_group" "this" {
  name              = "${local.base}-budget"
  resource_group_id = azurerm_resource_group.this.id
  amount            = var.budget_amount_usd
  time_grain        = "Monthly"

  time_period {
    start_date = var.budget_start_date
  }

  notification {
    enabled        = true
    threshold      = 100
    operator       = "GreaterThanOrEqualTo"
    threshold_type = "Actual"
    contact_emails = var.budget_contact_emails
  }

  notification {
    enabled        = true
    threshold      = 90
    operator       = "GreaterThan"
    threshold_type = "Forecasted"
    contact_emails = var.budget_contact_emails
  }

  lifecycle {
    ignore_changes = [time_period]
  }
}

# --- GitHub Actions deploys through OIDC (no long-lived secrets) ----------------

resource "azuread_application" "github" {
  display_name = "${local.base}-github-deployer"
}

resource "azuread_service_principal" "github" {
  client_id = azuread_application.github.client_id
}

resource "azuread_application_federated_identity_credential" "github_env" {
  application_id = azuread_application.github.id
  display_name   = "github-${var.env}"
  description    = "GitHub Actions jobs running in the ${var.env} environment"
  audiences      = ["api://AzureADTokenExchange"]
  issuer         = "https://token.actions.githubusercontent.com"
  subject        = "repo:${var.github_repository}:environment:${var.env}"
}

resource "azurerm_role_assignment" "github_contributor" {
  scope                = azurerm_resource_group.this.id
  role_definition_name = "Contributor"
  principal_id         = azuread_service_principal.github.object_id
}
