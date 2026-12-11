output "resource_group_name" {
  value = azurerm_resource_group.this.name
}

output "storage_account_name" {
  value = azurerm_storage_account.lake.name
}

output "lake_urls" {
  description = "abfss URL per container."
  value       = { for c in local.containers : c => "abfss://${c}@${azurerm_storage_account.lake.name}.dfs.core.windows.net/" }
}

output "key_vault_uri" {
  value = azurerm_key_vault.this.vault_uri
}

output "databricks_workspace_url" {
  value = "https://${azurerm_databricks_workspace.this.workspace_url}"
}

output "catalog_name" {
  value = databricks_catalog.this.name
}

output "github_deployer_client_id" {
  description = "Set as AZURE_CLIENT_ID in the GitHub environment for OIDC login."
  value       = azuread_application.github.client_id
}

output "tenant_id" {
  value = data.azurerm_client_config.current.tenant_id
}
