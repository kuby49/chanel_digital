# Fabric ingestion demo

Deploy four **new, dedicated** workspaces, then use one parameter-free Fabric
**Run** button to compare three ingestion paths using identical deterministic
sales data. No original tenant, existing demo items or exported definitions
are required.

| Workspace (fixed name) | Created content |
|---|---|
| `chanel-demo-producer` | Schema-enabled staging Lakehouse, published Spark environment, bundled notebook, `RunAllDemos` pipeline |
| `chanel-demo-mlv` | Schema-enabled Lakehouse, sales landing/header baseline, dimensions, file-backed Bronze and joined Silver MLVs, five-minute native full-lineage schedule |
| `chanel-demo-eventhouse` | Eventhouse, read/write KQL database/table/CSV mapping, OneLake mirroring, Lakehouse dimensions and shortcut |
| `chanel-demo-copy` | Schema-enabled Lakehouse, landing folder, `dbo.factsales`/dimensions, exact-file Copy Append pipeline, OneLake FileCreated Activator |

## Prerequisites

Use Python 3.10+ and Azure CLI locally. The deployer uses only the Python
standard library; the published Spark environment installs `requests` and
`azure-kusto-data`. Azure CLI must already be signed in as the intended
organizational **user**, with its current account in the configured tenant.
Select the tenant/configuration yourself before running; the deployer does
not log in, change `AZURE_CONFIG_DIR`, switch identities or alter MCP settings.

Supply an **existing Active Fabric capacity** that you can assign workspaces
to. F16 is the demo's sizing reference, not a hardcoded deployment target or
an automatic resize. Tenant settings/licensing must allow workspace and item
creation, Spark/MLVs, Eventhouse, Data Factory, Activator and OneLake events.
The user must have capacity Contributor/Admin access and permission to create
workspaces/connections; the resulting notebook user needs administration,
read/write and job/schedule access across all four new workspaces and KQL
administration/ingestion/query access. Conditional Access may require an
interactive Azure CLI reauthentication before starting.

The deployer enumerates **all visible workspace pages** and checks all four
exact names before its first cloud write. Any conflict stops deployment:
no existing workspace is reused, overwritten or deleted. Workspaces invisible
to the caller cannot be checked. All four workspaces use the chosen capacity;
the OneLake source and Activator are in the same workspace/region. No capacity
is created, started, resized or suspended.

## Deploy and validate

From the repository root in PowerShell:

```powershell
Copy-Item deployment-config.example.json deployment-config.json
# Edit tenant_id and capacity_id; optionally edit the deterministic data settings.
python deploy.py --config deployment-config.json --run
```

Default data is ten 1,000-row files, one minute apart, with USD integer minor
units. Limits are 100,000 facts, 3,660 dates, 10,000 products/customers and one
hour of file production. Verification waits at most the configured 60-3,600
seconds for eventual data visibility; lifecycle operations have their own
finite waits. Do not expect the run to finish at the final file's timestamp.

Keep the process running for **two one-time guided steps**; it prints links to
the actual newly created items:

1. In the **KQL database** Details, enable **OneLake > Availability** and apply
   it to existing tables, then type `ENABLED`. This is the **database-level**
   switch, not merely the table mirroring policy. No supported API readback is
   used for this switch: it remains explicitly **operator-confirmed**.
2. In Fabric Settings > Manage connections and gateways, create the specified
   new **Cloud Lakehouse** connection. Use **organizational account** sign-in
   with the same tenant/user and complete validation, then type `CONNECTED`.
   The deployer discovers that new name, checks Lakehouse/OAuth2/cloud
   properties and binds its ID. It does not invent WorkspaceIdentity or
   ServicePrincipal authentication. Successful data movement, not these
   connection properties alone, proves access.

The same deployment process publishes libraries through **Import external
libraries**, waits for environment publication, initializes empty targets with
the producer notebook, then publishes its final reset-and-run definition.
Notebook Lakehouse metadata and environment dependency are included in the
generated definition. Native schedules/triggers are disabled after setup.

`--run` then starts the combined pipeline once, monitors parent and notebook
jobs and requires a report from that **same pipeline Run**. The Fabric-side
verifier checks exact facts (including duplicates), per-batch counts,
minor-unit totals and dimension values/joins for **MLV Bronze, MLV Silver,
KQL sales, the mirrored OneLake shortcut and Copy**, plus exact landing
filenames/CSV bytes and stopped/drained native activity. Missing data can
settle within the bound; a mismatch/timeout fails explicitly. Nothing
substitutes a polling notebook for native MLV scheduling or native events.
Activator definition acceptance is not event delivery verification.

Generated files live in untracked `.deployment`: `demo-settings.json` and
`inventory.json` contain resource/operation/job IDs, guided confirmations and,
after a successful Run, reconciliation results. The notebook also retains
`Files/demo-verification.json` in producer staging and its normal output.
No credentials are saved. Without `--run`, the result is **provisioned**, not
**data-verified**; the database switch remains operator-confirmed in either case.

**Partial failures are not rolled back or resumed.** All known IDs and the
error are retained. The output directory must not already exist. Do not
blindly retry an uncertain create/upload/run: inspect the recorded operations
and partial resources first. There is deliberately no auto-delete, mutation
retry or resume framework. Choose an alternate `--output` only after that
inspection; it does not bypass the four-name conflict gate.

## Present and update

Open the printed `RunAllDemos` link and choose **Home > Run**, with no presenter
parameters. Each Run **deletes/recreates the dedicated demo sales state**,
restores dimensions, starts native activity, sends the same CSV bytes down all
three paths, stops/drains activity, and reconciles the results. Only use the
generated bindings for these dedicated workspaces; never point them at
production or shared datasets. Combined and Copy pipelines each serialize
runs with concurrency one and have no automatic activity retries.

Inspect `bronze.sales_files`/`silver.sales_joined`, KQL `SyntheticFactSales`
and Lakehouse `EventhouseFactSales`, and Copy `dbo.factsales`. Dimension tables
are `DimCustomer`, `DimProduct` and `DimDate`. Divide minor-unit amounts by 100
with decimal arithmetic for presentation.

On failure, inspect notebook/pipeline errors before another **Run** resets
and starts again. Driver interruption may prevent cleanup: verify the MLV
schedule/Activator are off and inspect outstanding jobs. The next Run first
stops/cancels only this deployment's known activity. Mirroring's five-minute
target and the trigger's three-minute settling delay are **not readiness or
delivery guarantees**; delayed/duplicate events cause explicit reconciliation
failures, not silent deduplication. Results and mirroring remain available
after a successful Run; the capacity is left unchanged.

After editing runtime helpers or generated settings, republish only the
producer definitions while no run is active:

```powershell
python demo-data-generator\publish_simple.py --settings .deployment\demo-settings.json
```

This does not provision new resources or start a Run. Keep settings private
and untracked. See [Eventhouse notes](demo-2-eventhouse/README-simple.md) and
[Copy notes](demo-3-onelake-events-copy/SIMPLE-DEMO.md).

## Validation status

Fresh-cloud acceptance is **pending explicit tenant/capacity selection**.
Offline compilation, generated-definition and dependency checks cannot prove
Fabric definition acceptance, guided UI state, event delivery or live data
propagation. Run the deployment with `--run` against an explicitly selected
target to establish those outcomes. No live deployment is implied by this repo.

API references: [environments](https://learn.microsoft.com/en-us/fabric/data-engineering/environment-public-api),
[MLVs](https://learn.microsoft.com/en-us/fabric/data-engineering/materialized-lake-views/materialized-lake-views-public-api),
[Eventhouse](https://learn.microsoft.com/en-us/fabric/real-time-intelligence/eventhouse-deploy-with-fabric-api),
[database OneLake availability](https://learn.microsoft.com/en-us/fabric/real-time-intelligence/event-house-onelake-availability),
[Lakehouse Copy authentication](https://learn.microsoft.com/en-us/fabric/data-factory/connector-lakehouse),
[fresh Activator definitions](https://learn.microsoft.com/en-us/fabric/real-time-hub/automate-event-consumption-rest-api-cicd).
