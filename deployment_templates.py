"""Fresh Copy and Activator definitions; no exported tenant assets."""

import base64
import copy
import json
from uuid import uuid4


WORKSPACES = {
    "shared": "chanel-demo-producer",
    "demo-1": "chanel-demo-mlv",
    "demo-2": "chanel-demo-eventhouse",
    "demo-3": "chanel-demo-copy",
}
COLUMNS = (
    ("SalesLineID", "Int64"), ("BatchID", "String"), ("SaleTimestamp", "DateTime"),
    ("CustomerID", "Int32"), ("ProductID", "Int32"), ("Date", "DateTime"),
    ("Quantity", "Int32"), ("UnitPriceMinorUnits", "Int64"),
    ("SalesAmountMinorUnits", "Int64"),
)


def definition(content, path):
    raw = json.dumps(content, separators=(",", ":")).encode("utf-8")
    return {"parts": [{"path": path, "payloadType": "InlineBase64",
                       "payload": base64.b64encode(raw).decode("ascii")}]}


def copy_pipeline(settings):
    demo = settings["demo-3"]

    def dataset(root, kind, options):
        return {
            "type": kind, "typeProperties": options,
            "connectionSettings": {"name": "CopyLakehouse", "properties": {
                "type": "Lakehouse",
                "typeProperties": {"workspaceId": demo["workspace_id"],
                                   "artifactId": demo["lakehouse_id"], "rootFolder": root},
                "externalReferences": {"connection": demo["connection_id"]},
            }},
        }

    source = dataset("Files", "DelimitedText", {
        "location": {
            "type": "LakehouseLocation", "folderPath": "incoming/sales",
            "fileName": {"type": "Expression",
                         "value": "@last(split(pipeline().parameters.sourceSubject, '/'))"},
        },
        "columnDelimiter": ",", "rowDelimiter": "\n", "encodingName": "UTF-8",
        "escapeChar": "\"", "quoteChar": "\"", "firstRowAsHeader": True,
    })
    source["schema"] = [{"name": name, "type": "String"} for name, _ in COLUMNS]
    sink = dataset("Tables", "LakehouseTable", {"schema": "dbo", "table": "factsales"})
    return {"properties": {
        "concurrency": 1,
        "parameters": {"sourceSubject": {"type": "String"}},
        "activities": [{
            "name": "CopyEventFile", "type": "Copy", "dependsOn": [],
            "policy": {"timeout": "0.00:15:00", "retry": 0},
            "typeProperties": {
                "source": {"type": "DelimitedTextSource", "datasetSettings": source,
                           "storeSettings": {"type": "LakehouseReadSettings", "recursive": False},
                           "formatSettings": {"type": "DelimitedTextReadSettings"}},
                "sink": {"type": "LakehouseTableSink", "tableActionOption": "Append",
                         "datasetSettings": sink},
                "enableStaging": False,
                "translator": {
                    "type": "TabularTranslator",
                    "mappings": [{"source": {"name": name, "type": "String"},
                                  "sink": {"name": name, "type": kind}} for name, kind in COLUMNS],
                    "typeConversion": True,
                    "typeConversionSettings": {
                        "allowDataTruncation": False, "treatBooleanAsNumber": False,
                    },
                },
            },
        }],
    }}


def activator_graph(settings):
    """Author for the explicitly requested, newly provisioned future source."""
    demo = settings["demo-3"]
    container, source, event, rule, action = (str(uuid4()) for _ in range(5))
    parent = {"targetUniqueIdentifier": container}

    def entity(identifier, kind, payload):
        return {"uniqueIdentifier": identifier, "type": kind, "payload": payload}

    def string(name, value):
        return {"name": name, "type": "string", "value": value}

    def step(name, rows):
        return {"name": name, "id": str(uuid4()), "rows": rows}

    def view(identifier, name, kind, template, steps):
        return entity(identifier, "timeSeriesView-v1", {
            "name": name, "description": "Created by: skills-for-fabric",
            "parentContainer": copy.deepcopy(parent), "definition": {
                "type": kind,
                "instance": json.dumps({"templateId": template, "templateVersion": "1.2.4",
                                        "steps": steps}, separators=(",", ":")),
                **({"settings": {"shouldRun": False, "shouldApplyRuleOnUpdate": False}}
                   if kind == "Rule" else {}),
            },
        })

    subject = {"kind": "FabricItemParameter", "type": "complex", "arguments": [
        string("parameterName", "sourceSubject"), string("parameterType", "String"),
        {"name": "parameterValue", "type": "complexArray", "values": [{
            "kind": "EventFieldReference", "type": "complexReference",
            "arguments": [string("fieldName", "___subject")],
        }]},
    ]}
    binding = [string("workspaceId", demo["workspace_id"]), string("itemId", demo["pipeline_id"]),
               string("itemType", "Pipeline"), string("jobType", "Pipeline"),
               string("fabricJobConnectionDocumentId", action),
               {"name": "additionalInformation", "type": "array", "values": []},
               {"name": "parameters", "type": "array", "values": [subject]}]
    return [
        entity(container, "container-v1", {"name": "Sales file events", "type": "rthSubscriptions"}),
        entity(source, "realTimeHubSource-v1", {
            "name": "Sales FileCreated", "parentContainer": copy.deepcopy(parent),
            "connection": {"scope": "Artifact", "tenantId": settings["tenant_id"],
                           "workspaceId": demo["workspace_id"], "artifactId": demo["lakehouse_id"],
                           "eventGroupType": "Microsoft.Fabric.OneLakeEvents"},
            "filterSettings": {"eventTypes": [{"name": "Microsoft.Fabric.OneLake.FileCreated"}],
                               "filters": [
                                   {"operatorType": "StringBeginsWith", "key": "subject",
                                    "values": ["/Files/incoming/sales/sales_"]},
                                   {"operatorType": "StringEndsWith", "key": "subject", "values": [".csv"]},
                               ]},
        }),
        view(event, "Created sales file", "Event", "SourceEvent", [
            step("SourceEventStep", [{"name": "SourceSelector", "kind": "SourceReference",
                                      "arguments": [string("entityId", source)]}])]),
        view(rule, "Append sales file", "Rule", "EventTrigger", [
            step("FieldsDefaultsStep", [{"name": "EventSelector", "kind": "Event", "arguments": [{
                "name": "event", "type": "complex", "kind": "EventReference",
                "arguments": [string("entityId", event)],
            }]}]),
            step("EventDetectStep", [{"name": "OnEveryValue", "kind": "OnEveryValue", "arguments": []}]),
            step("ActStep", [{"name": "FabricItemBinding", "kind": "FabricItemInvocation",
                             "arguments": binding}]),
        ]),
        entity(action, "fabricItemAction-v1", {
            "name": "Run Copy pipeline", "parentContainer": copy.deepcopy(parent),
            "fabricItem": {"itemId": demo["pipeline_id"], "workspaceId": demo["workspace_id"],
                           "itemType": "Pipeline"}, "jobType": "Pipeline",
        }),
    ]
