# Eventhouse path

Deploy through the [root entry point](../README.md). Database-level OneLake
availability is a guided UI prerequisite in that same process. Table-level
mirroring alone is insufficient.

Each Run disables **table mirroring**, clears the dedicated KQL sales table,
reenables table mirroring with a five-minute target, validates its actual
OneLake policy location and creates/updates the Lakehouse shortcut. It does
not toggle the database-level setting or delete Eventhouse-managed files.
The notebook restores Lakehouse dimensions and submits the same sales CSV
bytes as the other paths using synchronous `.ingest inline`. This command
is for demonstrations/prototyping, not production-scale ingestion.

Completion waits for native mirroring and independently reconciles both KQL
sales and the mirrored shortcut, including dimension joins, against generated
facts. Five minutes is not a visibility SLA. Results remain after completion;
failure cleanup does not remove data. A timed-out ingestion has an uncertain
outcome: inspect it before another Run resets the demo.
