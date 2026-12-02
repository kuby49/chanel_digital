"""Provision a fresh four-workspace demo using the existing Azure CLI user."""

import argparse
import base64
import json
import re
import shutil
import subprocess
import sys
import time
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from urllib.error import HTTPError
from urllib.parse import parse_qsl, unquote, urlencode, urlsplit, urlunsplit
from urllib.request import HTTPRedirectHandler, Request, build_opener
from uuid import UUID, uuid4

ROOT = Path(__file__).resolve().parent
sys.path[:0] = [str(ROOT / folder) for folder in (
    "demo-data-generator", "demo-2-eventhouse", "demo-3-onelake-events-copy")]
import fabric_assets
from deployment_templates import WORKSPACES, activator_graph, copy_pipeline, definition
from eventhouse_core import schema_commands

API = "https://api.fabric.microsoft.com"
TERMINAL = {"Completed", "Failed", "Cancelled", "Canceled", "Deduped"}


def guid(value):
    result = str(UUID(value))
    if UUID(result).int == 0:
        raise ValueError("A real, nonzero tenant/capacity/item UUID is required")
    return result


def config_file(path):
    config = json.loads(Path(path).read_text(encoding="utf-8"))
    if set(config) != {"tenant_id", "capacity_id", "data", "verification_timeout_seconds"}:
        raise ValueError("Use exactly the fields in deployment-config.example.json")
    config["tenant_id"], config["capacity_id"] = guid(config["tenant_id"]), guid(config["capacity_id"])
    data = config["data"]
    expected = {"seed", "start_date", "date_count", "product_count", "customer_count",
                "rows_per_file", "file_count", "interval_seconds", "currency"}
    if set(data) != expected or data["currency"] != "USD":
        raise ValueError("The demo requires the documented data fields and USD minor units")
    date.fromisoformat(data["start_date"])
    for key in ("seed", "date_count", "product_count", "customer_count", "rows_per_file",
                "file_count", "interval_seconds"):
        if type(data[key]) is not int or data[key] < (0 if key in {"seed", "interval_seconds"} else 1):
            raise ValueError(f"Invalid data.{key}")
    if data["rows_per_file"] * data["file_count"] > 100000:
        raise ValueError("This small demonstration supports at most 100,000 sales rows")
    if data["date_count"] > 3660 or max(data["customer_count"], data["product_count"]) > 10000:
        raise ValueError("Use at most 3,660 dates and 10,000 products/customers")
    date.fromisoformat(data["start_date"]) + timedelta(days=data["date_count"] - 1)
    if (type(config["verification_timeout_seconds"]) is not int
            or not 60 <= config["verification_timeout_seconds"] <= 3600):
        raise ValueError("verification_timeout_seconds must be between 60 and 3600")
    if (data["file_count"] - 1) * data["interval_seconds"] > 3600:
        raise ValueError("Sales production must finish within one hour")
    return config


def _az(*args):
    az = shutil.which("az")
    if not az:
        raise RuntimeError("Azure CLI is required; sign in explicitly before deployment")
    result = subprocess.run([az, *args, "-o", "json"], capture_output=True, text=True, timeout=120)
    if result.returncode:
        raise RuntimeError(f"Azure CLI {' '.join(args[:2])} failed: {result.stderr.strip()[:2000]}")
    return json.loads(result.stdout)


class AzureIdentity:
    def __init__(self, tenant):
        self.tenant, self.principal, self.cache = guid(tenant), None, {}
        account = _az("account", "show")
        if guid(account["tenantId"]) != self.tenant or account["user"]["type"].lower() != "user":
            raise RuntimeError("Select the configured tenant with an organizational USER before running; no login was changed")
        self.token(API)
        print(f"Using current Azure CLI user in tenant {self.tenant}; no login or MCP configuration changed.", flush=True)

    def token(self, audience):
        cached = self.cache.get(audience)
        if cached and cached[1] > time.time() + 300:
            return cached[0]
        result = _az("account", "get-access-token", "--tenant", self.tenant, "--resource", audience)
        token = result["accessToken"]
        claims = json.loads(base64.urlsafe_b64decode(token.split(".")[1] + "==="))
        principal = guid(claims["oid"])
        if guid(claims["tid"]) != self.tenant or (self.principal and principal != self.principal):
            raise RuntimeError("Token identity changed; deployment stopped without switching accounts")
        if claims["exp"] <= time.time() + 60:
            raise RuntimeError("Azure CLI returned an expired token")
        self.principal = principal
        self.cache[audience] = token, claims["exp"]
        return token


class _NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


class FabricAPI:
    def __init__(self, identity, record=lambda *_: None):
        self.identity, self.record = identity, record
        self.opener = build_opener(_NoRedirect())

    def request(self, method, path, body=None, *, skill="spark-cli", raw=None, content_type=None):
        url = API + path if path.startswith("/v1/") else path
        parts = urlsplit(url)
        regional = (re.fullmatch(r"wabi-[a-z0-9-]+\.analysis\.windows\.net", parts.hostname or "")
                    and re.fullmatch(r"/v1/operations/[a-f0-9-]{36}(?:/result)?", parts.path)
                    and method == "GET")
        if (parts.scheme != "https" or parts.netloc != parts.hostname or parts.fragment
                or not parts.path.startswith("/v1/")
                or not (parts.hostname == "api.fabric.microsoft.com" or regional)):
            raise ValueError("Refusing an unexpected Fabric URL")
        data = raw if raw is not None else (json.dumps(body).encode() if body is not None else None)
        headers = {"Authorization": "Bearer " + self.identity.token(API),
                   "Accept": "application/json", "x-ms-fabric-skill": skill}
        if data is not None:
            headers["Content-Type"] = content_type or "application/json"
        request = Request(url, method=method, data=data, headers=headers)
        try:
            with self.opener.open(request, timeout=120) as response:
                payload = response.read()
                return response.status, response.headers, json.loads(payload) if payload else None
        except HTTPError as error:
            code = "Unknown"
            try:
                payload = json.loads(error.read(65536))
                code = payload.get("errorCode", "Unknown")
            except (ValueError, UnicodeError):
                pass
            raise RuntimeError(
                f"Fabric {method} {parts.path}: HTTP {error.code}, {code}; "
                "no mutation was retried. Inspect partial resources/operations before any new attempt."
            ) from None

    def all(self, path, *, skill="spark-cli", key="value"):
        rows, seen = [], set()
        original = urlsplit(path)
        while path:
            if path in seen:
                raise RuntimeError("Fabric pagination repeated a page")
            seen.add(path)
            _, _, body = self.request("GET", path, skill=skill)
            rows.extend(body[key])
            token = body.get("continuationToken")
            if token:
                query = [(k, v) for k, v in parse_qsl(original.query) if k != "continuationToken"]
                path = urlunsplit(original._replace(query=urlencode(query + [("continuationToken", unquote(token))])))
            elif body.get("continuationUri"):
                next_path = urlsplit(body["continuationUri"])
                if (next_path.scheme != "https" or next_path.netloc != "api.fabric.microsoft.com"
                        or next_path.path != original.path or next_path.fragment):
                    raise RuntimeError("Unsafe or incomplete Fabric continuation; cannot establish dependency/conflict coverage")
                path = next_path.geturl()
            else:
                path = None
        return rows

    def operation(self, method, path, body=None, *, skill="spark-cli", result=False, **kwargs):
        status, headers, response = self.request(method, path, body, skill=skill, **kwargs)
        if status != 202:
            return response
        operation = guid(headers["x-ms-operation-id"])
        location = headers.get("Location", API + "/v1/operations/" + operation)
        if urlsplit(location).path != "/v1/operations/" + operation:
            raise RuntimeError(f"Unexpected operation Location for {operation}; inspect before retrying")
        self.record("operation", {"id": operation, "path": path, "skill": skill})
        print(f"Accepted operation {operation}: {path}", flush=True)
        deadline = time.monotonic() + 1800
        while True:
            delay = int(headers.get("Retry-After", "5"))
            if delay < 0 or time.monotonic() + delay >= deadline:
                raise TimeoutError(f"Operation {operation} did not finish; inspect before retrying")
            time.sleep(max(1, delay))
            _, headers, state = self.request("GET", location, skill=skill)
            if state["status"] == "Succeeded":
                result_url = urlsplit(location)._replace(path=urlsplit(location).path + "/result").geturl()
                return self.request("GET", result_url, skill=skill)[2] if result else None
            if state["status"] not in {"NotStarted", "Running"}:
                raise RuntimeError(f"Fabric operation {operation} ended with {state['status']}")

    def create(self, workspace, collection, name, *, skill="spark-cli", **options):
        path = f"/v1/workspaces/{workspace}/{collection}"
        item = self.operation("POST", path, {"displayName": name, **options}, skill=skill, result=True)
        if not item or not item.get("id"):
            matches = [row for row in self.all(path, skill=skill) if row["displayName"] == name]
            if len(matches) != 1:
                raise RuntimeError(f"Creation of {name} has no unambiguous ID; inspect operation, do not retry")
            item = matches[0]
        item_id = guid(item["id"])
        self.record("item", {"workspace_id": workspace, "id": item_id, "collection": collection, "name": name})
        print(f"Created {name}: {item_link(workspace, collection, item_id)}", flush=True)
        return item_id

    def run_job(self, workspace, item, kind):
        path = f"/v1/workspaces/{workspace}/items/{item}/jobs/instances"
        if any(job["status"] not in TERMINAL for job in self.all(path)):
            raise RuntimeError("A job is already active; no second run was submitted")
        status, headers, _ = self.request("POST", path + "?jobType=" + kind, {})
        if status != 202:
            raise RuntimeError("Job start returned an unexpected response; inspect before retrying")
        job = guid(urlsplit(headers["Location"]).path.rstrip("/").rsplit("/", 1)[-1])
        self.record("job", {"workspace_id": workspace, "item_id": item, "id": job, "kind": kind})
        print(f"Started {kind} job {job}", flush=True)
        return job

    def wait_job(self, workspace, item, job, timeout=21600):
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            _, _, current = self.request("GET", f"/v1/workspaces/{workspace}/items/{item}/jobs/instances/{job}")
            status = current["status"]
            if status in TERMINAL:
                if status != "Completed":
                    raise RuntimeError(f"Job {job} ended with {status}: {current.get('failureReason')}")
                return
            if status not in {"NotStarted", "InProgress"}:
                raise RuntimeError(f"Unknown job state {status} for {job}")
            time.sleep(15)
        raise TimeoutError(f"Job {job} still has not completed; it was not automatically cancelled")


def item_link(workspace, collection, item):
    collection = {"dataPipelines": "pipelines", "kqlDatabases": "databases"}.get(collection, collection)
    return f"https://app.fabric.microsoft.com/groups/{workspace}/{collection}/{item}"


def publish_runtime(api, settings, *, setup=False):
    shared = settings["shared"]
    notebook = fabric_assets.notebook_definition(
        shared["workspace_id"], shared["staging_lakehouse_id"], shared["staging_lakehouse_name"],
        shared["producer_environment_id"], settings=settings, setup=setup)
    api.operation("POST", f"/v1/workspaces/{shared['workspace_id']}/notebooks/"
                  f"{shared['producer_notebook_id']}/updateDefinition", {"definition": notebook})
    if not setup:
        pipeline = fabric_assets.pipeline_definition(shared["workspace_id"], shared["producer_notebook_id"])
        api.operation("POST", f"/v1/workspaces/{shared['workspace_id']}/dataPipelines/"
                      f"{shared['wrapper_pipeline_id']}/updateDefinition", {"definition": pipeline})


def confirm(message, word):
    print(message, flush=True)
    if input(f"Type {word} to continue this deployment, or anything else to stop: ").strip() != word:
        raise RuntimeError("Operator confirmation not supplied; partial resources retained")


def controls_stopped(api, settings):
    demo = settings["demo-1"]
    path = (f"/v1/workspaces/{demo['workspace_id']}/lakehouses/{demo['lakehouse_id']}"
            f"/jobs/RefreshMaterializedLakeViews/schedules/{demo['refresh_schedule_id']}")
    if api.request("GET", path)[2]["enabled"]:
        raise RuntimeError("MLV refresh schedule is still enabled")
    demo = settings["demo-3"]
    graph = api.operation("POST", f"/v1/workspaces/{demo['workspace_id']}/reflexes/"
                          f"{demo['activator_rule_id']}/getDefinition", {}, skill="activator-cli", result=True)
    from simple_demo3 import _rule
    parts = graph["definition"]["parts"]
    entities = json.loads(base64.b64decode(next(p["payload"] for p in parts if p["path"] == "ReflexEntities.json")))
    if _rule(entities)["settings"]["shouldRun"]:
        raise RuntimeError("Activator is still enabled")
    return True


def provision(api, config, save, record):
    names = set(WORKSPACES.values())
    conflicts = [row for row in api.all("/v1/workspaces") if row["displayName"] in names]
    if conflicts:
        raise RuntimeError("Workspace name conflicts; nothing created: " +
                           ", ".join(f"{row['displayName']} ({row['id']})" for row in conflicts))
    matches = [row for row in api.all("/v1/capacities") if row["id"].lower() == config["capacity_id"]]
    if len(matches) != 1 or matches[0]["state"] != "Active":
        raise RuntimeError("Configured capacity is not visible and Active; it will not be created/resumed/resized")
    capacity = matches[0]
    if not capacity.get("region"):
        raise RuntimeError("Capacity region is missing")
    settings = {
        "tenant_id": config["tenant_id"], "capacity": {"id": capacity["id"], "name": capacity["displayName"],
                                                       "size": capacity["sku"], "region": capacity["region"]},
        "data": config["data"],
        "verification": {"timeout_seconds": config["verification_timeout_seconds"], "poll_seconds": 15},
    }
    for key, name in WORKSPACES.items():
        workspace = api.operation("POST", "/v1/workspaces", {
            "displayName": name, "capacityId": config["capacity_id"],
            "description": "Dedicated reset-and-run synthetic ingestion demo",
        })
        workspace_id = guid(workspace["id"])
        record("workspace", {"id": workspace_id, "name": name})
        settings[key] = {"workspace_id": workspace_id, "workspace_name": name}
        save(settings)
        deadline = time.monotonic() + 600
        while True:
            live = api.request("GET", f"/v1/workspaces/{workspace_id}")[2]
            if live.get("capacityId") == config["capacity_id"] and live.get("capacityAssignmentProgress") == "Completed":
                break
            if time.monotonic() >= deadline:
                raise TimeoutError(f"Workspace {workspace_id} capacity assignment did not complete")
            time.sleep(5)
        region = lambda value: re.sub(r"\s+", "", value).lower()
        if region(live.get("capacityRegion", "")) != region(capacity["region"]):
            raise RuntimeError(f"Workspace {workspace_id} is not in the selected capacity region")
        lakehouse_name = {"shared": "ProducerStaging", "demo-1": "MlvLakehouse",
                          "demo-2": "SalesLakehouse", "demo-3": "CopyLakehouse"}[key]
        lakehouse = api.create(workspace_id, "lakehouses", lakehouse_name,
                              creationPayload={"enableSchemas": key != "demo-2"})
        settings[key].update(lakehouse_id=lakehouse, lakehouse_name=lakehouse_name)
        properties = api.request("GET", f"/v1/workspaces/{workspace_id}/lakehouses/{lakehouse}")[2]["properties"]
        if key != "demo-2" and properties.get("defaultSchema") != "dbo":
            raise RuntimeError(f"Lakehouse {lakehouse} is not schema-enabled")
        save(settings)

    shared, mlv, event, copy = (settings[key] for key in WORKSPACES)
    shared["staging_lakehouse_id"] = shared.pop("lakehouse_id")
    shared["staging_lakehouse_name"] = shared.pop("lakehouse_name")
    workspace = shared["workspace_id"]
    environment = api.create(workspace, "environments", "ProducerEnvironment")
    shared["producer_environment_id"] = environment
    save(settings)
    env_path = f"/v1/workspaces/{workspace}/environments/{environment}"
    boundary = "fabric-" + uuid4().hex
    yml = (ROOT / "demo-data-generator" / "environment.yml").read_bytes()
    multipart = (f"--{boundary}\r\nContent-Disposition: form-data; name=\"file\"; "
                 "filename=\"environment.yml\"\r\nContent-Type: application/octet-stream\r\n\r\n").encode() + yml + f"\r\n--{boundary}--\r\n".encode()
    api.operation("POST", env_path + "/staging/libraries/importExternalLibraries", raw=multipart,
                  content_type=f"multipart/form-data; boundary={boundary}")
    api.operation("POST", env_path + "/staging/publish?beta=false", {})
    deadline = time.monotonic() + 1800
    while True:
        state = api.request("GET", env_path)[2]["properties"]["publishDetails"]["state"]
        if state == "Success":
            break
        if state not in {"Running", "Waiting"}:
            raise RuntimeError(f"Environment publish ended with {state}")
        if time.monotonic() >= deadline:
            raise TimeoutError("Environment publish has not completed")
        time.sleep(15)
    shared["producer_notebook_id"] = api.create(workspace, "notebooks", "RunDemo")
    shared["wrapper_pipeline_id"] = api.create(workspace, "dataPipelines", "RunAllDemos")
    save(settings)

    mlv.update(landing_path="Files/incoming/sales", bronze_schema="bronze", bronze_view="sales_files",
               silver_schema="silver", silver_view="sales_joined", refresh_interval_minutes=5)
    now = datetime.now(timezone.utc)
    schedule = api.operation("POST", f"/v1/workspaces/{mlv['workspace_id']}/lakehouses/{mlv['lakehouse_id']}"
                             "/jobs/RefreshMaterializedLakeViews/schedules", {
        "enabled": False, "configuration": {"type": "Cron", "interval": 5, "localTimeZoneId": "UTC",
            "startDateTime": now.strftime("%Y-%m-%dT%H:%M:%SZ"),
            "endDateTime": (now + timedelta(days=1)).strftime("%Y-%m-%dT%H:%M:%SZ")},
    })
    mlv["refresh_schedule_id"] = guid(schedule["id"])
    record("schedule", {"workspace_id": mlv["workspace_id"], "id": mlv["refresh_schedule_id"]})
    save(settings)

    event["eventhouse_id"] = api.create(event["workspace_id"], "eventhouses", "SalesEventhouse", skill="eventhouse-cli")
    event.update(kql_database_name="SalesDatabase", sales_table="SyntheticFactSales", csv_mapping="SalesCsvV1",
                 shortcut_name="EventhouseFactSales", target_latency_minutes=5)
    properties = definition({"databaseType": "ReadWrite", "parentEventhouseItemId": event["eventhouse_id"]},
                            "DatabaseProperties.json")
    properties["parts"].append({
        "path": "DatabaseSchema.kql", "payloadType": "InlineBase64",
        "payload": base64.b64encode(("\n".join(schema_commands(event["sales_table"], event["csv_mapping"])[:2]) + "\n").encode()).decode(),
    })
    event["kql_database_id"] = api.create(event["workspace_id"], "kqlDatabases", event["kql_database_name"],
                                         skill="eventhouse-cli", definition=properties)
    endpoints = api.request("GET", f"/v1/workspaces/{event['workspace_id']}/eventhouses/{event['eventhouse_id']}",
                            skill="eventhouse-cli")[2]["properties"]
    event.update(query_endpoint=endpoints["queryServiceUri"], ingestion_endpoint=endpoints["ingestionServiceUri"])
    save(settings)
    confirm("Open " + item_link(event["workspace_id"], "kqlDatabases", event["kql_database_id"]) +
            "\nSelect the DATABASE (not just its table), Details > OneLake > Availability > Enabled. "
            "Apply to existing tables. This database-level setting has no supported readback used here.", "ENABLED")
    record("operator-confirmed", {"setting": "database-level OneLake availability",
                                "database_id": event["kql_database_id"], "api_verified": False})

    copy.update(landing_path="Files/incoming/sales", destination_table="dbo.factsales")
    connections = api.all("/v1/connections")
    known_connections = {row["id"] for row in connections}
    connection_name = "chanel-demo-copy-" + copy["workspace_id"][:8]
    if any(row["displayName"] == connection_name for row in connections):
        raise RuntimeError(f"Connection name conflict: {connection_name}")
    confirm("Copy Lakehouse: " + item_link(copy["workspace_id"], "lakehouses", copy["lakehouse_id"]) +
            "\nIn Fabric Settings > Manage connections and gateways > New, create a CLOUD Lakehouse connection "
            f"named {connection_name}. Edit credentials and sign in with the SAME organizational account/tenant. "
            "Do not use WorkspaceIdentity or ServicePrincipal credentials. Complete connection validation.", "CONNECTED")
    matches = [row for row in api.all("/v1/connections") if row["displayName"] == connection_name
               and row["id"] not in known_connections]
    if len(matches) != 1:
        raise RuntimeError("Could not discover exactly one newly created named Lakehouse connection")
    connection = api.request("GET", "/v1/connections/" + guid(matches[0]["id"]))[2]
    if (connection["connectionDetails"]["type"] != "Lakehouse"
            or connection["credentialDetails"]["credentialType"] != "OAuth2"
            or connection["connectivityType"] != "ShareableCloud"
            or connection["credentialDetails"].get("skipTestConnection") is True):
        raise RuntimeError("Connection must be a validated ShareableCloud Lakehouse OAuth2 connection")
    copy["connection_id"] = guid(connection["id"])
    record("connection", {"id": copy["connection_id"], "name": connection_name, "authentication": "OAuth2"})
    save(settings)
    copy["pipeline_id"] = api.create(copy["workspace_id"], "dataPipelines", "CopySalesFile",
                                    definition=definition(copy_pipeline(settings), "pipeline-content.json"))
    save(settings)
    graph = activator_graph(settings)
    copy["activator_rule_id"] = api.create(copy["workspace_id"], "reflexes", "SalesFileCreated",
                                          skill="activator-cli", definition=definition(graph, "ReflexEntities.json"))
    save(settings)
    actual = api.operation("POST", f"/v1/workspaces/{copy['workspace_id']}/reflexes/{copy['activator_rule_id']}"
                           "/getDefinition", {}, skill="activator-cli", result=True)
    retained = json.loads(base64.b64decode(next(p["payload"] for p in actual["definition"]["parts"]
                                               if p["path"] == "ReflexEntities.json")))
    for sent in graph:
        found = [row for row in retained if row["uniqueIdentifier"] == sent["uniqueIdentifier"]]
        if len(found) != 1 or found[0]["type"] != sent["type"]:
            raise RuntimeError("Activator graph references were not retained")
        for key in ("connection", "filterSettings", "fabricItem", "jobType"):
            if key in sent["payload"] and found[0]["payload"].get(key) != sent["payload"][key]:
                raise RuntimeError(f"Activator {key} readback differs")
        if "definition" in sent["payload"]:
            before, after = sent["payload"]["definition"], found[0]["payload"]["definition"]
            if json.loads(before["instance"]) != json.loads(after["instance"]) or before.get("settings") != after.get("settings"):
                raise RuntimeError("Activator rule or source/action references differ")

    publish_runtime(api, settings, setup=True)
    setup_job = api.run_job(shared["workspace_id"], shared["producer_notebook_id"], "RunNotebook")
    api.wait_job(shared["workspace_id"], shared["producer_notebook_id"], setup_job)
    publish_runtime(api, settings)
    controls_stopped(api, settings)
    return settings


def run_and_verify(api, settings):
    shared = settings["shared"]
    workspace, pipeline = shared["workspace_id"], shared["wrapper_pipeline_id"]
    job = api.run_job(workspace, pipeline, "Pipeline")
    api.wait_job(workspace, pipeline, job)
    now = datetime.now(timezone.utc)
    activity = api.request("POST", f"/v1/workspaces/{workspace}/datapipelines/pipelineruns/{job}/queryactivityruns", {
        "filters": [], "lastUpdatedAfter": (now - timedelta(days=1)).isoformat(),
        "lastUpdatedBefore": (now + timedelta(days=1)).isoformat(),
    })[2]
    notebooks = [row for row in activity["value"] if row["activityName"] == "RunProducer"
                 and row["activityType"] == "TridentNotebook"]
    if len(notebooks) != 1:
        raise RuntimeError("Cannot identify the producer notebook activity; parent success is not acceptance")
    api.wait_job(workspace, shared["producer_notebook_id"], guid(notebooks[0]["activityRunId"]), timeout=60)
    url = (f"https://onelake.blob.fabric.microsoft.com/{workspace}/{shared['staging_lakehouse_id']}"
           "/Files/demo-verification.json")
    request = Request(url, headers={
        "Authorization": "Bearer " + api.identity.token("https://storage.azure.com/"),
        "x-ms-version": "2021-08-06",
    })
    with build_opener(_NoRedirect()).open(request, timeout=60) as response:
        verified = json.load(response)
    if verified.get("pipeline_run_id") != job or verified.get("status") != "data-verified":
        raise RuntimeError("Missing or stale independent data verification; parent status alone is not acceptance")
    controls_stopped(api, settings)
    return verified


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", type=Path, default=ROOT / "deployment-config.json")
    parser.add_argument("--output", type=Path, default=ROOT / ".deployment")
    parser.add_argument("--run", action="store_true", help="Run the fresh demo once and require data verification")
    args = parser.parse_args()
    config = config_file(args.config)
    identity = AzureIdentity(config["tenant_id"])
    args.output.mkdir(parents=True, exist_ok=False)
    inventory = {"outcome": "creating", "resources": []}

    def record(kind, value):
        inventory["resources"].append({"kind": kind, **value})
        (args.output / "inventory.json").write_text(json.dumps(inventory, indent=2) + "\n", encoding="utf-8")

    def save(settings):
        (args.output / "demo-settings.json").write_text(json.dumps(settings, indent=2) + "\n", encoding="utf-8")

    api = FabricAPI(identity, record)
    try:
        settings = provision(api, config, save, record)
        inventory["outcome"] = "provisioned; database toggle operator-confirmed; data not yet verified"
        record("provisioned", {"controls_stopped": True})
        if args.run:
            verified = run_and_verify(api, settings)
            inventory["outcome"] = "data-verified; database toggle remains operator-confirmed"
            record("data-verified", verified)
        print(inventory["outcome"], flush=True)
        shared = settings["shared"]
        print("Presenter Run: " + item_link(shared["workspace_id"], "dataPipelines", shared["wrapper_pipeline_id"]), flush=True)
    except Exception as error:
        inventory["outcome"] = "incomplete; inspect partial resources and operation IDs before any new attempt"
        record("stopped", {"automatic_cleanup": False, "error_type": type(error).__name__, "error": str(error)})
        print(f"Deployment incomplete. Retained IDs and operations: {args.output / 'inventory.json'}", file=sys.stderr)
        raise


if __name__ == "__main__":
    main()
