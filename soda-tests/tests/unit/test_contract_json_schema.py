import json
from pathlib import Path

import soda_core

SCHEMA_PATH = Path(soda_core.__file__).parent / "contracts" / "soda_data_contract_json_schema_1_0_0.json"


def _metric_check_schemas(node):
    """Collect the metric check object schemas (dataset-level and column-level)."""
    found = []
    if isinstance(node, dict):
        metric = node.get("metric")
        if isinstance(metric, dict):
            for variant in metric.get("oneOf", []):
                properties = variant.get("properties", {})
                if "expression" in properties and "query" in properties:
                    found.append(variant)
        for value in node.values():
            found.extend(_metric_check_schemas(value))
    elif isinstance(node, list):
        for item in node:
            found.extend(_metric_check_schemas(item))
    return found


def test_metric_check_schema_allows_filter_only_with_expression():
    # No JSON Schema validator is in the test dependencies, so this pins the
    # schema structure that produces the validation behaviour: 'filter' is a
    # known property (additionalProperties is false) and the query branch of
    # the expression/query oneOf rejects it.
    schema = json.loads(SCHEMA_PATH.read_text())
    metric_schemas = _metric_check_schemas(schema)
    assert len(metric_schemas) == 2
    for metric_schema in metric_schemas:
        assert metric_schema["additionalProperties"] is False
        assert metric_schema["properties"]["filter"] == {"$ref": "#/$defs/check_filter"}
        branches = {tuple(branch["required"]): branch for branch in metric_schema["oneOf"]}
        assert branches[("expression",)]["not"] == {"required": ["query"]}
        assert branches[("query",)]["not"] == {"anyOf": [{"required": ["expression"]}, {"required": ["filter"]}]}
