#!/usr/bin/env bash
# Step 1 + Step 3 (Azure side): Databricks workspace, Access Connector, RBAC on ADLS.
# Run in Azure Cloud Shell (bash) or locally after `az login`.
# Cloud Shell: if it asks to create a storage account, pick "No storage account required"
# (its default region may violate your Azure for Students region policy).
# REVIEW BEFORE RUNNING: region=westus2, RG=rg-self-healing-platform, role scoped to selfhealdp1 only.
set -euo pipefail

RG="rg-self-healing-platform"
LOC="westus2"
WS="dbw-selfheal"
AC="ac-selfheal"                 # Access Connector (managed identity for Unity Catalog)
SA="selfhealdp1"
# "trial" = Premium features with free DBUs for 14 days. If serverless options don't
# appear in the workspace, switch to "premium" (az databricks workspace update --sku premium).
SKU="trial"

az extension add --name databricks --upgrade -y

# 1) Workspace (classic/hybrid, so you keep serverless AND a single-node fallback)
az databricks workspace create \
  --resource-group "$RG" --name "$WS" --location "$LOC" --sku "$SKU"

# 2) Access Connector with a system-assigned managed identity
az databricks access-connector create \
  --resource-group "$RG" --name "$AC" --location "$LOC" --identity-type SystemAssigned

AC_ID=$(az databricks access-connector show -g "$RG" -n "$AC" --query id -o tsv)
AC_PID=$(az databricks access-connector show -g "$RG" -n "$AC" --query identity.principalId -o tsv)
SA_ID=$(az storage account show -g "$RG" -n "$SA" --query id -o tsv)

# 3) Let the connector read/write the lake
az role assignment create --assignee-object-id "$AC_PID" --assignee-principal-type ServicePrincipal \
  --role "Storage Blob Data Contributor" --scope "$SA_ID"

# Least privilege: only add this in v3, when Auto Loader file-notification mode needs it.
# az role assignment create --assignee-object-id "$AC_PID" --assignee-principal-type ServicePrincipal \
#   --role "Storage Queue Data Contributor" --scope "$SA_ID"

# Container deliberately NOT covered by any UC external location -> used by the
# permission_denied failure scenario. Leave it empty.
az storage container create --account-name "$SA" --name restricted-zone --auth-mode key

echo
echo "Workspace URL: https://$(az databricks workspace show -g "$RG" -n "$WS" --query workspaceUrl -o tsv)"
echo "Access Connector ID (paste into 02_uc_storage_credential.sh):"
echo "$AC_ID"
