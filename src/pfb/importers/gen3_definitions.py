"""Canonical Gen3 ``_definitions.yaml`` / ``_terms.yaml`` for the LinkML import path.

``linkml2gen3_dict`` emits ``$ref``s such as
``_definitions.yaml#/ubiquitous_properties``, ``#/data_file_properties``,
``#/to_one`` and ``#/to_one_project``.  A LinkML schema carries no Gen3
definitions of its own, so they are taken from ``gdcdictionary`` (the canonical
Gen3 dictionary, already a pypfb dependency) rather than vendored here.  The
definitions ``$ref`` into ``_terms.yaml`` for their ``term`` metadata, so the
terms are loaded alongside them.
"""

import os

import gdcdictionary
import yaml

_SCHEMAS_DIR = os.path.join(os.path.dirname(gdcdictionary.__file__), "schemas")


def _load(name):
    with open(os.path.join(_SCHEMAS_DIR, name)) as f:
        return yaml.safe_load(f)


GEN3_DEFINITIONS = _load("_definitions.yaml")
GEN3_TERMS = _load("_terms.yaml")
