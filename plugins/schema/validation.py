"""
Validate payloads against LIMS JSON schemas in plugins/schema using Pydantic.
Loads .schema.json files and optionally returns typed Pydantic models.
"""
from __future__ import annotations

import json
import os
from typing import Any

import jsonschema
from pydantic import ValidationError as PydanticValidationError

import importlib.util as _ilu
import os as _os

_models_path = _os.path.join(_os.path.dirname(_os.path.abspath(__file__)), "models.py")
_models_spec = _ilu.spec_from_file_location("lims_schema_models", _models_path)
_models_mod = _ilu.module_from_spec(_models_spec)
_models_spec.loader.exec_module(_models_mod)  # type: ignore[union-attr]
DeliverablesInfoPayload = _models_mod.DeliverablesInfoPayload
SampleUpdatePayload = _models_mod.SampleUpdatePayload

_SCHEMA_DIR = os.path.dirname(os.path.abspath(__file__))

# Map schema name (no .schema.json) to (schema_file_name, model_class)
_SCHEMA_REGISTRY: dict[str, tuple[str, type]] = {
    "DeliverablesInfo": ("DeliverablesInfo.schema.json", DeliverablesInfoPayload),
    "SampleUpdate": ("SampleUpdate.schema.json", SampleUpdatePayload),
}


def _load_schema(schema_name: str) -> dict[str, Any]:
    """Load JSON schema from plugins/schema by name (e.g. DeliverablesInfo, SampleUpdate)."""
    if schema_name not in _SCHEMA_REGISTRY:
        raise ValueError(
            f"Unknown schema: {schema_name}. "
            f"Supported: {list(_SCHEMA_REGISTRY.keys())}"
        )
    filename = _SCHEMA_REGISTRY[schema_name][0]
    path = os.path.join(_SCHEMA_DIR, filename)
    if not os.path.isfile(path):
        raise FileNotFoundError(f"Schema file not found: {path}")
    with open(path, encoding="utf-8") as f:
        return json.load(f)


def validate_lims_payload(
    schema_name: str,
    data: dict[str, Any],
    *,
    return_model: bool = True,
) -> dict[str, Any] | DeliverablesInfoPayload | SampleUpdatePayload:
    """
    Validate a payload against a LIMS JSON schema and optionally return a Pydantic model.

    Args:
        schema_name: One of "DeliverablesInfo", "SampleUpdate".
        data: Raw dict payload (e.g. from LIMS API).
        return_model: If True, return the corresponding Pydantic model; else return validated dict.

    Returns:
        Validated dict or the Pydantic model instance.

    Raises:
        jsonschema.ValidationError: When data does not conform to the JSON schema.
        pydantic.ValidationError: When data cannot be parsed into the Pydantic model (if return_model=True).
        ValueError: When schema_name is not supported.
        FileNotFoundError: When the schema file is missing.
    """
    schema = _load_schema(schema_name)
    jsonschema.validate(instance=data, schema=schema)

    if not return_model:
        return data

    model_class = _SCHEMA_REGISTRY[schema_name][1]
    return model_class.model_validate(data)


def validate_deliverables_info(data: dict[str, Any]) -> DeliverablesInfoPayload:
    """Validate and return typed DeliverablesInfo payload (LIMS API response)."""
    return validate_lims_payload("DeliverablesInfo", data, return_model=True)


def validate_sample_update(data: dict[str, Any]) -> SampleUpdatePayload:
    """Validate and return typed SampleUpdate payload (LIMS webhook)."""
    return validate_lims_payload("SampleUpdate", data, return_model=True)
