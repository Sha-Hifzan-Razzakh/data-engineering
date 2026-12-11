# --- Groups (account level) -------------------------------------------------------
# Unity Catalog grants need account groups, so groups are created with the account
# provider and assigned to this workspace.

locals {
  region_groups = { for r in var.berka_regions : "analysts_${r}" => "Analysts limited to the ${replace(r, "_", " ")} region by row filters" }

  groups = merge(
    {
      data_engineers = "Full access to every schema; build and operate pipelines"
      analysts       = "Read masked gold data"
      auditors       = "Read gold and governance tables, including audit results"
    },
    local.region_groups,
  )

  schemas = {
    bronze     = "Raw copies, append-only"
    silver     = "Typed, conformed rows"
    gold       = "Star schema and aggregates for readers"
    quarantine = "Rows that failed a quality rule"
    ctl        = "Pipeline config, watermarks and run audit"
    gov        = "Mask functions, row filters and governance logs"
    backup     = "Nightly deep clones of gold"
  }

  reader_groups = concat(["analysts", "auditors"], keys(local.region_groups))
}

resource "databricks_group" "this" {
  provider     = databricks.account
  for_each     = local.groups
  display_name = each.key
}

resource "databricks_mws_permission_assignment" "this" {
  provider     = databricks.account
  for_each     = local.groups
  workspace_id = azurerm_databricks_workspace.this.workspace_id
  principal_id = databricks_group.this[each.key].id
  permissions  = ["USER"]
}

# --- Catalog and schemas ----------------------------------------------------------

resource "databricks_catalog" "this" {
  name          = "e1_bank_${var.env}"
  comment       = "Epic 1 UAE bank data platform (${var.env}). Managed by Terraform."
  storage_root  = databricks_external_location.lake["catalog"].url
  force_destroy = var.env == "dev"

  properties = {
    epic = "e1"
    env  = var.env
  }
}

resource "databricks_schema" "this" {
  for_each     = local.schemas
  catalog_name = databricks_catalog.this.name
  name         = each.key
  comment      = each.value
}

# --- Grants -------------------------------------------------------------------------
# databricks_grants is authoritative for each securable: anything not listed is revoked.

resource "databricks_grants" "catalog" {
  catalog = databricks_catalog.this.name

  grant {
    principal  = "data_engineers"
    privileges = ["ALL_PRIVILEGES"]
  }

  dynamic "grant" {
    for_each = toset(local.reader_groups)
    content {
      principal  = grant.value
      privileges = ["USE_CATALOG"]
    }
  }

  depends_on = [databricks_mws_permission_assignment.this]
}

resource "databricks_grants" "gold" {
  schema = databricks_schema.this["gold"].id

  dynamic "grant" {
    for_each = toset(local.reader_groups)
    content {
      principal  = grant.value
      privileges = ["USE_SCHEMA", "SELECT"]
    }
  }

  depends_on = [databricks_mws_permission_assignment.this]
}

resource "databricks_grants" "gov" {
  schema = databricks_schema.this["gov"].id

  grant {
    principal  = "auditors"
    privileges = ["USE_SCHEMA", "SELECT"]
  }

  # Mask functions and row filters run for every reader, so readers need EXECUTE.
  dynamic "grant" {
    for_each = toset(concat(["analysts"], keys(local.region_groups)))
    content {
      principal  = grant.value
      privileges = ["USE_SCHEMA", "EXECUTE"]
    }
  }

  depends_on = [databricks_mws_permission_assignment.this]
}

resource "databricks_grants" "external_locations" {
  for_each          = local.containers
  external_location = databricks_external_location.lake[each.key].id

  grant {
    principal  = "data_engineers"
    privileges = ["READ_FILES", "WRITE_FILES", "CREATE_EXTERNAL_TABLE"]
  }

  depends_on = [databricks_mws_permission_assignment.this]
}
