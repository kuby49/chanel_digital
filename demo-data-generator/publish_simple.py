"""Publish the reset-and-run producer definitions to the existing Fabric items."""

import json
import re
import shutil
import subprocess
import time
from pathlib import Path
from urllib.parse import urlsplit
from urllib.request import HTTPRedirectHandler, Request, build_opener
from uuid import UUID

import fabric_assets


ROOT = Path(__file__).resolve().parent.parent


class _NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


class FabricClient:
    def __init__(self, token):
        self.token = token
        self.opener = build_opener(_NoRedirect())

    def request(self, method, url, payload=None):
        data = None if payload is None else json.dumps(payload).encode("utf-8")
        request = Request(url, data=data, method=method, headers={
            "Authorization": "Bearer " + self.token,
            "Accept": "application/json",
            "Content-Type": "application/json",
            "x-ms-fabric-skill": "spark-cli",
        })
        with self.opener.open(request, timeout=60) as response:
            body = response.read()
            return response.status, response.headers, json.loads(body) if body else None

    def poll(self, operation, location, delay):
        operation = str(UUID(operation))
        parts = urlsplit(location or "")
        host = parts.hostname or ""
        if (parts.scheme != "https" or parts.netloc != host or parts.query or parts.fragment
                or parts.path != f"/v1/operations/{operation}"
                or not (host == "api.fabric.microsoft.com"
                        or re.fullmatch(r"wabi-[a-z0-9-]+\.analysis\.windows\.net", host))):
            raise RuntimeError("Unsafe or missing operation location; inspect Fabric before retrying")
        deadline = time.monotonic() + 600
        while time.monotonic() < deadline:
            time.sleep(delay)
            _, headers, body = self.request("GET", location)
            status = body["status"]
            if status == "Succeeded":
                return
            if status not in ("NotStarted", "Running"):
                raise RuntimeError(f"Fabric operation {operation} ended with {status}; inspect before retrying")
            delay = _retry_after(headers)
        raise TimeoutError(f"Fabric operation {operation} did not finish; inspect before retrying")


def _retry_after(headers):
    value = headers.get("Retry-After", "1")
    if not re.fullmatch(r"[0-9]{1,9}", value):
        raise ValueError("Invalid Retry-After header; inspect Fabric before retrying")
    return max(1, int(value))


def publish(client, settings):
    shared = settings["shared"]
    workspace = shared["workspace_id"]
    notebook = shared["producer_notebook_id"]
    pipeline = shared["wrapper_pipeline_id"]
    definitions = (
        ("notebooks", notebook, fabric_assets.notebook_definition(
            workspace, shared["staging_lakehouse_id"], shared["staging_lakehouse_name"],
            shared["producer_environment_id"], default_lakehouse=shared["notebook_default_lakehouse"])),
        ("dataPipelines", pipeline, fabric_assets.pipeline_definition(workspace, notebook)),
    )
    for kind, item_id, definition in definitions:
        path = f"https://api.fabric.microsoft.com/v1/workspaces/{workspace}/items/{item_id}/updateDefinition"
        status, headers, _ = client.request("POST", path, {"definition": definition})
        if status == 202:
            operation = headers.get("x-ms-operation-id")
            location = headers.get("Location")
            if not operation:
                raise RuntimeError(f"{kind} update was accepted without an operation ID; inspect Fabric before retrying")
            print(f"{kind} update accepted; operation {operation}", flush=True)
            client.poll(operation, location, _retry_after(headers))
        elif status != 200:
            raise RuntimeError(f"{kind} update returned unexpected HTTP {status}")
        print(f"{kind} definition updated.", flush=True)


def main():
    settings = json.loads((ROOT / "demo-settings.json").read_text(encoding="utf-8"))
    executable = shutil.which("az")
    if not executable:
        raise RuntimeError("Azure CLI is required to obtain the signed-in Fabric token")
    result = subprocess.run(
        [executable, "account", "get-access-token", "--tenant", settings["tenant_id"],
         "--resource", "https://api.fabric.microsoft.com", "--query", "accessToken", "-o", "tsv"],
        text=True, capture_output=True, check=True, timeout=120)
    token = result.stdout.strip()
    if not token:
        raise RuntimeError("Azure CLI returned no Fabric token")
    publish(FabricClient(token), settings)


if __name__ == "__main__":
    main()
