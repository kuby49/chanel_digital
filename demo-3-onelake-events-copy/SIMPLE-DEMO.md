# OneLake events / Copy path

The [root deployer](../README.md) creates a **fresh** exact-file CSV Copy
Append pipeline and a fresh Activator graph. No exported pipeline/Activator
or legacy guard/audit data is required. Organizational-account Lakehouse
connection sign-in is a guided step; the resulting connection ID is checked
and bound in the same process.

The source selects this new Lakehouse's FileCreated events with subjects
beginning `/Files/incoming/sales/sales_` and ending `.csv`. The rule passes
`___subject` as `sourceSubject`; Copy reads
`@last(split(pipeline().parameters.sourceSubject, '/'))`. There is one Copy
activity, explicit nine-column mapping, Append semantics, no wildcard scan,
no automatic retry and pipeline concurrency one. Source and Activator share
the new Copy workspace/region.

Run resets only these dedicated landing/fact/dimension targets, enables the
rule and waits 180 seconds before publishing. The delay is not proof of
subscription readiness. Normal completion waits for batches, disables the
rule, drains jobs, then independently checks exact rows, duplicates, totals,
joins and files. Trigger definition acceptance alone proves no delivery.
Failures are surfaced; there is no replay/deduplication framework. On failure,
cleanup disables the rule and cancels known active Copy jobs, leaving results.
Queued late events can still expose a failure: inspect run history before
resetting and starting again.
