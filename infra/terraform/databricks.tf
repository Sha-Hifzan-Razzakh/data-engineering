# --- Workspace and Unity Catalog storage access ---------------------------------

resource "azurerm_databricks_workspace" "this" {
  name                        = "${local.base}-dbw"
  resource_group_name         = azurerm_resource_group.this.name
  location                    = azurerm_resource_group.this.location
  sku                         = "premium" # Unity Catalog masks and row filters need premium
  managed_resource_group_name = "${local.base}-dbw-managed-rg"
  tags                        = local.tags # propagated to clusters for cost attribution
}

# Managed identity Unity Catalog uses to reach the lake.
resource "azurerm_databricks_access_connector" "this" {
  name                = "${local.base}-uc-connector"
  resource_group_name = azurerm_resource_group.this.name
  location            = azurerm_resource_group.this.location

  identity {
    type = "SystemAssigned"
  }

  tags = local.tags
}

resource "azurerm_role_assignment" "connector_blob" {
  scope                = azurerm_storage_account.lake.id
  role_definition_name = "Storage Blob Data Contributor"
  principal_id         = azurerm_databricks_access_connector.this.identity[0].principal_id
}

resource "databricks_storage_credential" "lake" {
  name    = "${replace(local.base, "-", "_")}_lake"
  comment = "Managed identity access to the ${var.env} lake. Managed by Terraform."

  azure_managed_identity {
    access_connector_id = azurerm_databricks_access_connector.this.id
  }

  depends_on = [azurerm_role_assignment.connector_blob]
}

resource "databricks_external_location" "lake" {
  for_each        = local.containers
  name            = "${replace(local.base, "-", "_")}_${each.key}"
  url             = "abfss://${each.key}@${azurerm_storage_account.lake.name}.dfs.core.windows.net/"
  credential_name = databricks_storage_credential.lake.id
  comment         = "${each.key} container of the ${var.env} lake. Managed by Terraform."

  depends_on = [azurerm_storage_container.lake]
}
