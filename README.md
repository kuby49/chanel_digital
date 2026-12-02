# Fabric ingestion demo

The parameter-free Fabric pipeline demonstrates three paths using the same
synthetic sales data: file-backed Materialized Lake Views (MLV), Eventhouse
with OneLake availability, and OneLake events triggering a Copy activity.
The default settings use ten 1,000-row files at one-minute intervals.

## Scope and prerequisites

This is a **publisher for existing Fabric items**, not a fresh-resource
provisioner. `demo-settings.json` contains the original MCAP tenant, workspace,
item, schedule, connection and endpoint bindings. To use another environment,
create and configure the equivalent resources first and replace **all**
bindings with those belonging to that environment. Merely changing the tenant
or workspace IDs is insufficient. The publisher updates existing items and
does not create them or configure the other prerequisites below.

Required resources and access:

- Fabric capacity and four workspaces accessible to the signed-in identity;
  the original settings describe F16. The settings do not resize, resume or
  validate capacity.
- A producer workspace with an existing pipeline, notebook, staging
  Lakehouse and published notebook environment. The notebook's configured
  default Lakehouse must be schema-enabled. Install the dependencies in
  `demo-data-generator/environment.yml` in that environment, including
  `azure-kusto-data`. The notebook identity needs access across all four
  workspaces and permission to obtain Fabric, OneLake and Kusto tokens.
- Demo 1: a schema-enabled Lakehouse and an existing full-lineage MLV refresh
  schedule, with permissions to edit the schedule, run and cancel refreshes,
  and create/drop the demo MLVs and dimension tables.
- Demo 2: an Eventhouse, KQL database and Lakehouse. Enable **database-level
  OneLake availability** in the database UI; reset does not enable it. The
  identity needs KQL table administration, ingestion and query permissions,
  plus access to create the Lakehouse shortcut and dimensions. Stop any
  previously queued ingestion before the first simplified Run.
- Demo 3: a Lakehouse, OAuth2 Lakehouse connection, Activator with a OneLake
  `FileCreated` source and pipeline action, and a Copy pipeline. Complete the
  one-time integration in [Demo 3 setup](demo-3-onelake-events-copy/SIMPLE-DEMO.md);
  the publisher below does **not** configure this pipeline or Activator.
  The identity must edit the Activator, manage pipeline jobs and write the
  Lakehouse. The action must pass the event subject as `sourceSubject`.

The landing folders and named tables are **dedicated demo targets**. A Run
stops known demo activity, deletes landing data, drops/recreates MLVs and
tables, and clears the Eventhouse sales table. Do not bind these settings to
production data or unrelated resources.

## Publish

Install Python 3 and Azure CLI, sign in to the tenant in `demo-settings.json`
and verify the selected identity has the permissions above. Configure the
settings for the existing resources, then from the repository root run:

```powershell
python demo-data-generator\publish_simple.py
```

This obtains a Fabric token from Azure CLI and updates the producer notebook
and combined pipeline definitions in place. It does not start a Run. It
bundles the current settings and helper modules in the notebook: republish
after changing them. Updates may be asynchronous. If publication fails or
times out, inspect the reported operation and item definitions in Fabric
before retrying; one item may already have been updated.

## Present

Resume the capacity if needed. Open the configured combined pipeline in Fabric
and choose **Home > Run**; there are no presenter parameters. The producer
resets the dedicated targets, starts their native prerequisites, sends the
files and stops the refresh schedule and event trigger after processing.
Inspect the configured Lakehouses and KQL database:

| Path | Results |
|---|---|
| MLV | `bronze.sales_files` and `silver.sales_joined` |
| Eventhouse | `SyntheticFactSales` and the `EventhouseFactSales` Lakehouse shortcut |
| Activator / Copy | `dbo.factsales` and the dimension tables |

If a Run fails, inspect the pipeline and notebook errors and Run again to
reset and restart; it does not resume a partial run. Mirroring and event
delivery are asynchronous; the five-minute mirroring target and three-minute
trigger settling wait are not guarantees. For the configured MCAP setup, a
manual combined pipeline and notebook Run completed on F16 on 2026-11-26,
but downstream results and consecutive Runs were not independently verified.
No live deployment or reset is implied by publishing this repository.

See [Eventhouse details](demo-2-eventhouse/README-simple.md) and
[Copy setup](demo-3-onelake-events-copy/SIMPLE-DEMO.md).
