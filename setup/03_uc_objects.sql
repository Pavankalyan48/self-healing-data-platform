-- Step 3: Unity Catalog objects. Run in a SQL editor / notebook on serverless (or the Serverless Starter Warehouse).

-- External location covering the whole container
CREATE EXTERNAL LOCATION IF NOT EXISTS loc_ecommerce_lake
  URL 'abfss://ecommerce-lake@selfhealdp1.dfs.core.windows.net/'
  WITH (STORAGE CREDENTIAL cred_selfhealdp1)
  COMMENT 'Olist raw data, policies, and UC managed storage for the self-healing platform';

-- Quick read test (should list the 4 Olist CSVs)
LIST 'abfss://ecommerce-lake@selfhealdp1.dfs.core.windows.net/raw-data/';

-- Your own catalog with managed storage in YOUR lake (auto-provisioned metastores have no
-- metastore-level storage, so MANAGED LOCATION is required here)
CREATE CATALOG IF NOT EXISTS selfheal
  MANAGED LOCATION 'abfss://ecommerce-lake@selfhealdp1.dfs.core.windows.net/uc-managed/'
  COMMENT 'Self-Healing Data Platform Agent';

CREATE SCHEMA IF NOT EXISTS selfheal.ecommerce COMMENT 'Olist pipeline tables (domain 1)';
CREATE SCHEMA IF NOT EXISTS selfheal.ops       COMMENT 'Incidents, audit log, eval results';
-- v3: CREATE SCHEMA IF NOT EXISTS selfheal.payments COMMENT 'PaySim pipeline (domain 2)';

-- Volume over raw files: lets the agent's read-only tools list/read files via UC paths
CREATE EXTERNAL VOLUME IF NOT EXISTS selfheal.ecommerce.raw
  LOCATION 'abfss://ecommerce-lake@selfhealdp1.dfs.core.windows.net/raw-data/';
-- -> /Volumes/selfheal/ecommerce/raw/olist_orders_dataset.csv etc.

-- Where the failure injector writes corrupted copies (raw-data/ is never modified).
-- Kept separate from raw-data/ and uc-managed/ so paths never overlap.
CREATE EXTERNAL VOLUME IF NOT EXISTS selfheal.ecommerce.scenarios
  LOCATION 'abfss://ecommerce-lake@selfhealdp1.dfs.core.windows.net/scenarios/';

-- Ops tables (incidents, audit log, eval results): run sql/ops_tables.sql next.
