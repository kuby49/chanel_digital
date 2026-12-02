"""Republish definitions for an existing deployment, without starting a Run."""

import argparse
import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))
from deploy import AzureIdentity, FabricAPI, publish_runtime


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--settings", type=Path, required=True)
    args = parser.parse_args()
    settings = json.loads(args.settings.read_text(encoding="utf-8"))
    publish_runtime(FabricAPI(AzureIdentity(settings["tenant_id"])), settings)
    print("Notebook and parameter-free pipeline updated; no Run started.")


if __name__ == "__main__":
    main()
