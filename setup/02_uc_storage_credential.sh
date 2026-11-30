#!/usr/bin/env bash
# Step 3 (Databricks side): register the Access Connector as a Unity Catalog storage credential.
# Prereq: Databricks CLI >= 0.2xx  ->  databricks auth login --host https://adb-XXXX.azuredatabricks.net
# (Alternative: Catalog Explorer > External data > Credentials > Create credential > Azure Managed Identity)
set -euo pipefail

AC_ID="/subscriptions/<SUB_ID>/resourceGroups/rg-self-healing-platform/providers/Microsoft.Databricks/accessConnectors/ac-selfheal"

databricks storage-credentials create --json "{
  \"name\": \"cred_selfhealdp1\",
  \"comment\": \"Managed identity for selfhealdp1 ADLS Gen2\",
  \"azure_managed_identity\": { \"access_connector_id\": \"${AC_ID}\" }
}"

# Sanity check: should list ecommerce-lake contents once RBAC has propagated (can take ~5 min)
databricks storage-credentials validate --json '{
  "storage_credential_name": "cred_selfhealdp1",
  "url": "abfss://ecommerce-lake@selfhealdp1.dfs.core.windows.net/"
}'
