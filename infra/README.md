# Infrastructure (Terraform)

Azure and Databricks Unity Catalog for Epic 1, P6 governance. One configuration, two
environments (`dev`, `prod`), each with its own resource group, lake, Key Vault, workspace
and catalog (`e1_bank_dev`, `e1_bank_prod`).

## What it creates

| File | Resources |
| --- | --- |
| `main.tf` | Resource group; ADLS Gen2 (containers landing, bronze, silver, gold, backup, catalog); lifecycle rules (bronze to cool after 30 days, landing deleted after 90); Key Vault (RBAC); monthly budget with alerts at 100% actual and 90% forecasted; GitHub OIDC deployer |
| `databricks.tf` | Premium workspace; access connector (managed identity); storage credential; one external location per container |
| `catalog.tf` | Account groups (`data_engineers`, `analysts`, `analysts_<region>` for the 8 Berka regions, `auditors`) assigned to the workspace; catalog and schemas (bronze, silver, gold, quarantine, ctl, gov, backup); grants |
| `outputs.tf` | Lake URLs, Key Vault URI, workspace URL, catalog name, OIDC client id |

Every resource carries cost tags (`project`, `epic`, `env`, `cost_center`, `managed_by`);
workspace tags flow to clusters, so cost reports split by environment and project.

## Bootstrap order

1. **State storage (once, by hand or with the Azure CLI):** a resource group, a storage account
   and a `tfstate` container. Copy `terraform/envs/dev.backend.hcl.example` to
   `terraform/envs/dev.backend.hcl` and fill it in (that file is git-ignored).
2. **Sign in:** `az login`, then export `ARM_SUBSCRIPTION_ID` and
   `TF_VAR_databricks_account_id`. You need Owner on the subscription and Databricks account
   admin (for account groups).
3. **Plan and apply dev:**
   ```bash
   cd infra/terraform
   terraform init -backend-config=envs/dev.backend.hcl
   terraform plan -var-file=envs/dev.tfvars -out dev.tfplan
   terraform apply dev.tfplan
   ```
4. **Wire up GitHub:** set repository variables `AZURE_CLIENT_ID` (output
   `github_deployer_client_id`), `AZURE_TENANT_ID`, `AZURE_SUBSCRIPTION_ID`,
   `DATABRICKS_ACCOUNT_ID`, `TFSTATE_RESOURCE_GROUP`, `TFSTATE_STORAGE_ACCOUNT`, and create a
   `dev` environment. The `terraform` workflow then also runs `plan` on pull requests.
5. **Prod** only after dev works: a separate backend key and `envs/prod.tfvars`.

## Cost guard

- The budget alerts at USD 100 a month (actual) and at 90% forecasted; the P6 target is
  under USD 150 of the USD 200 trial credit.
- Start the Azure credit only when P6 begins; it expires after 30 days.
- Use serverless or single-node compute with 15-minute auto-stop (set in the jobs, not here).
- Bronze moves to the cool tier after 30 days; landing files are deleted after 90.

## Destroy

```bash
terraform destroy -var-file=envs/dev.tfvars
```

`dev` sets `force_destroy` on the catalog so it can be removed with its schemas. `prod` keeps
Key Vault purge protection on and the catalog protected; empty it deliberately first.
Key Vault soft-delete keeps a deleted vault for 7 days; its name can't be reused until then.

## CI

`.github/workflows/terraform.yml` runs `terraform fmt -check`, `init -backend=false` and
`validate` on every pull request touching `infra/`. `plan` runs only when the Azure variables
above exist. Nothing in CI runs `apply`.
