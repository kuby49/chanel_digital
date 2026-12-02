"""Reconcile the demo's actual data, not just its pipeline status."""

import csv
import io
import json
import time
from datetime import datetime, timezone
from urllib.request import Request, build_opener

from simple_data import HEADER, batch_id, dimensions, sales_csv


class DataMismatch(RuntimeError):
    pass


def expected_batches(data):
    batches = {}
    rows = []
    for number in range(1, data["file_count"] + 1):
        batch = list(csv.DictReader(io.StringIO(sales_csv(data, number).decode("utf-8"))))
        batches[batch_id(number)] = {
            "rows": len(batch),
            "amount_minor_units": sum(int(row["SalesAmountMinorUnits"]) for row in batch),
        }
        rows.extend(batch)
    return batches, rows


def _frame(spark, rows, columns):
    return spark.createDataFrame(
        [tuple(None if row[name] is None else str(row[name]) for name in columns) for row in rows],
        ", ".join(f"`{name}` STRING" for name in columns))


def _facts(frame):
    from pyspark.sql import functions as F
    types = ("bigint", "string", "timestamp", "int", "int", "date", "int", "bigint", "bigint")
    return frame.select(*(F.col(name).cast(kind).alias(name) for name, kind in zip(HEADER, types)))


def _equal(label, actual, expected):
    actual = actual.select(*expected.columns)
    missing = expected.exceptAll(actual).limit(1).count()
    extra = actual.exceptAll(expected).limit(1).count()
    if missing or extra:
        raise DataMismatch(f"{label}: missing/changed rows={bool(missing)}, unexpected/duplicate rows={bool(extra)}")


def _totals(frame):
    from pyspark.sql import functions as F
    return {row["BatchID"]: {"rows": row["rows"], "amount_minor_units": row["amount_minor_units"]}
            for row in frame.groupBy("BatchID").agg(
                F.count("*").alias("rows"),
                F.sum("SalesAmountMinorUnits").alias("amount_minor_units")).collect()}


def _dimension_frames(context, demo, schema):
    from pyspark.sql import functions as F
    import simple_demo3

    settings = context["config"][demo]
    workspace = settings["workspace_name"]
    prefix = ".".join("`" + name.replace("`", "``") + "`"
                      for name in (workspace, settings["lakehouse_name"], schema) if name)
    frames = {}
    for name, rows in dimensions(context["config"]["data"]).items():
        expected = _frame(context["spark"], rows, list(rows[0]))
        for field in simple_demo3._DIMENSIONS[name].split(","):
            column, kind = field.strip().split()
            expected = expected.withColumn(column, F.col(column).cast(kind))
        if schema:
            actual = context["spark"].read.table(prefix + f".`{name}`")
        else:
            from simple_demo3 import _lakehouse_root
            actual = context["spark"].read.format("delta").load(_lakehouse_root(settings) + "/Tables/" + name)
        _equal(f"{demo} {name}", actual, expected)
        frames[name] = actual
    return frames


def _joined(facts, dims):
    return (facts.join(dims["DimCustomer"], ["CustomerID"], "inner")
            .join(dims["DimProduct"], ["ProductID"], "inner")
            .join(dims["DimDate"], ["Date"], "inner"))


def _check_data(context, expected):
    import notebookutils
    import simple_demo1
    import simple_demo2
    import simple_demo3
    from azure.kusto.data import ClientRequestProperties

    spark, config = context["spark"], context["config"]
    endpoint = notebookutils.conf.get("trident.onelake.endpoint").removeprefix("https://").rstrip("/")
    _, _, bronze, silver = simple_demo1._names(context)
    dims1 = _dimension_frames(context, "demo-1", config["demo-1"]["silver_schema"])
    bronze_frame, silver_frame = spark.read.table(bronze), spark.read.table(silver)
    _equal("MLV Bronze facts", _facts(bronze_frame), expected)
    _equal("MLV Bronze dimension join", _joined(_facts(bronze_frame), dims1), _joined(expected, dims1))
    _equal("MLV Silver facts", _facts(silver_frame), expected)
    joined = _joined(expected, dims1)
    _equal("MLV Silver joined dimension values", silver_frame, joined)

    event = config["demo-2"]
    dims2 = _dimension_frames(context, "demo-2", None)
    options = ClientRequestProperties()
    options.set_option("notruncation", True)
    with simple_demo2._client(context) as client:
        result = simple_demo2._checked(client.execute_query(
            event["kql_database_name"], event["sales_table"] + " | project " + ", ".join(HEADER), options))
        rows = [{name: row[name] for name in HEADER} for row in result.primary_results[0]]
    kql = _facts(_frame(spark, rows, HEADER))
    _equal("KQL facts", kql, expected)
    _equal("KQL dimension join", _joined(kql, dims2), _joined(expected, dims2))
    path = (f"abfss://{event['workspace_id']}@{endpoint}/{event['lakehouse_id']}"
            f"/Tables/{event['shortcut_name']}")
    mirrored = _facts(spark.read.format("delta").load(path))
    _equal("Mirrored OneLake shortcut facts", mirrored, expected)
    _equal("Mirrored OneLake dimension join", _joined(mirrored, dims2), _joined(expected, dims2))

    demo3 = config["demo-3"]
    dims3 = _dimension_frames(context, "demo-3", "dbo")
    copied = _facts(spark.read.format("delta").load(simple_demo3._lakehouse_root(demo3) + "/Tables/dbo/factsales"))
    _equal("Copy facts", copied, expected)
    _equal("Copy dimension join", _joined(copied, dims3), _joined(expected, dims3))
    return {name: _totals(frame) for name, frame in (
        ("MLV Bronze", _facts(bronze_frame)), ("MLV Silver", _facts(silver_frame)),
        ("KQL", kql), ("OneLake shortcut", mirrored), ("Copy", copied))}


def _check_files(context):
    import notebookutils
    from simple_demo3 import _NoRedirect

    config = context["config"]
    expected = {f"sales_{number:04d}.csv": sales_csv(config["data"], number)
                for number in range(1, config["data"]["file_count"] + 1)}
    endpoint = notebookutils.conf.get("trident.onelake.endpoint").removeprefix("https://").rstrip("/")
    for key in ("demo-1", "demo-3"):
        demo = config[key]
        files = dict(expected)
        if key == "demo-1":
            files["bootstrap_header_only_v1.csv"] = (",".join(HEADER) + "\n").encode()
        landing = (f"abfss://{demo['workspace_id']}@{endpoint}/"
                   f"{demo['lakehouse_id']}/{demo['landing_path']}")
        if {entry.name for entry in notebookutils.fs.ls(landing)} != set(files):
            raise DataMismatch(f"{key}: landing filenames differ from the expected files")
        for name, content in files.items():
            url = (f"https://onelake.blob.fabric.microsoft.com/{demo['workspace_id']}/"
                   f"{demo['lakehouse_id']}/{demo['landing_path']}/{name}")
            request = Request(url, headers={
                "Authorization": "Bearer " + context["get_token"]("https://storage.azure.com/"),
                "x-ms-version": "2021-08-06",
            })
            with build_opener(_NoRedirect()).open(request, timeout=60) as response:
                if response.read() != content:
                    raise DataMismatch(f"{key}: {name} differs from the deterministic CSV")


def _controls_stopped(context):
    import simple_demo1
    import simple_demo3

    if simple_demo1._request(context, "GET", simple_demo1._schedule(context))["enabled"]:
        raise DataMismatch("MLV refresh schedule is still enabled")
    if any(row["status"] not in simple_demo1.TERMINAL for row in simple_demo1._jobs(context)):
        raise DataMismatch("MLV refresh jobs are still active")
    demo = context["config"]["demo-3"]
    _, graph = simple_demo3._read_graph(context, simple_demo3._base(demo) + "/reflexes/" + demo["activator_rule_id"])
    if simple_demo3._rule(graph)["settings"]["shouldRun"]:
        raise DataMismatch("Activator is still enabled")
    if any(row["status"] not in simple_demo3._TERMINAL for row in simple_demo3._jobs(context)):
        raise DataMismatch("Copy pipeline jobs are still active")


def verify(context):
    import notebookutils
    from pyspark.errors import AnalysisException

    config = context["config"]
    batches, rows = expected_batches(config["data"])
    expected = _facts(_frame(context["spark"], rows, HEADER))
    deadline = time.monotonic() + config["verification"]["timeout_seconds"]
    while True:
        try:
            _check_files(context)
            observed = _check_data(context, expected)
            if set(observed) != {"MLV Bronze", "MLV Silver", "KQL", "OneLake shortcut", "Copy"}:
                raise RuntimeError("Data verification did not cover all five required surfaces")
            if any(actual != batches for actual in observed.values()):
                raise DataMismatch("Batch counts or minor-unit totals differ from the generator")
            _controls_stopped(context)
            break
        except AnalysisException as error:
            if error.getErrorClass() not in {
                "PATH_NOT_FOUND", "DELTA_TABLE_NOT_FOUND", "DELTA_MISSING_DELTA_TABLE", "TABLE_OR_VIEW_NOT_FOUND",
            }:
                raise
            last_error = str(error)
        except DataMismatch as error:
            last_error = str(error)
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise TimeoutError("Demo data verification did not converge: " + last_error)
        print("Waiting for data verification: " + last_error, flush=True)
        time.sleep(min(config["verification"]["poll_seconds"], remaining))

    report = {
        "status": "data-verified", "pipeline_run_id": context["pipeline_run_id"],
        "verified_at_utc": datetime.now(timezone.utc).isoformat(),
        "batches": batches, "rows": len(rows),
        "amount_minor_units": sum(batch["amount_minor_units"] for batch in batches.values()),
        "observed_batches_by_surface": observed,
        "dimension_joins": "exact rows and values matched",
        "files": "exact names and deterministic CSV bytes matched",
        "native_activity": "MLV schedule and Activator disabled; jobs drained",
        "database_onelake_setting": "operator-confirmed, not API-verified",
    }
    shared = config["shared"]
    endpoint = notebookutils.conf.get("trident.onelake.endpoint").removeprefix("https://").rstrip("/")
    path = (f"abfss://{shared['workspace_id']}@{endpoint}/{shared['staging_lakehouse_id']}"
            "/Files/demo-verification.json")
    if not notebookutils.fs.put(path, json.dumps(report, indent=2), True):
        raise RuntimeError("Could not save this Run's data verification")
    print(json.dumps(report, indent=2), flush=True)
    return report
