# Azure Databricks serverless jobs, in Japan East

The pipeline runs as Databricks Jobs on serverless compute in a Premium Azure Databricks workspace in Japan East, paid from an Azure for Students credit.

A feasibility test on 2026-12-24 set the constraints. The subscription may only deploy to Korea Central, Japan East, Indonesia Central, East Asia and Australia East (Databricks is not offered in Indonesia Central, and East Asia's core quota is held by another project's deallocated VM). The free 14-day Databricks trial is not allowed on this subscription type, so the workspace is Premium and is billed only while compute runs. Unity Catalog worked without a directory administrator: the workspace came with its own default catalog. A serverless PySpark job ran in 26 seconds; a classic single 4-core node also started, after about 8 minutes, and the first node size tried was unavailable.

Serverless was chosen over a classic single node because it is not capped by the subscription's 6-core regional quota and starts in seconds. Classic compute on one `Standard_D4ds_v4` node stays the fallback.

## Consequences

- Cost is per use and harder to predict, so a hard budget (USD 30) with an Azure budget alert is set, and a small run is measured before any full one.
- The workspace is created with Terraform and destroyed between recordings.
- The Landing area and all tables live in the project's own ADLS Gen2 storage account, which Unity Catalog reaches through a managed identity. The workspace creator could register it without help from a directory administrator.
