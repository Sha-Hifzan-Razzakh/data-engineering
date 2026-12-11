# Remote state in Azure Storage. Values come from -backend-config at init time:
#   terraform init -backend-config=envs/dev.backend.hcl
# For validation in CI: terraform init -backend=false
terraform {
  backend "azurerm" {
    use_azuread_auth = true
  }
}
