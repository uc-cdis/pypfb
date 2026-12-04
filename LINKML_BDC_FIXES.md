# Fixes to `feat/link-ml` (branch `feat/link-ml-bdc-fixes`)

Branched from `feat/link-ml` at `cc8c500`. These came up while building a PFB from
the BDC example datasets (BDCHM schema) with `pfb from linkml` and exporting it
with `pfb to tsv`. Each fix was reproduced and tested on synthetic data only.

## What changed

**`src/pfb/importers/gen3_definitions.py` (new).** `linkml.py` imports
`GEN3_DEFINITIONS` from this module, but it was never committed, so the branch
didn't run as pushed. I rebuilt it by loading `_definitions.yaml` and `_terms.yaml`
from `gdcdictionary`. The definitions `$ref` into `_terms.yaml`, so
`_build_data_dictionary` now adds it as well. If your local copy is different,
yours should win.

**`src/pfb/importers/linkml.py`**

- **TSV input keeps record ids.** Ids were worked out after the columns were
  renamed, so the TSV path lost them. Links between records then pointed at
  generated ids.
- **New `--on-invalid error|null` option (default `error`).** A value the schema
  doesn't allow, such as a non-enum value or text in a number column, used to
  abort the Avro writer without saying where. A new `_RecordChecker` validates
  each record first:
  - `error` stops with `node.field` and the record number, but not the value
    (the data may be controlled);
  - `null` writes null instead and prints a count per field at the end.
- **Unknown fields.** Keys that aren't fields of their node are dropped and
  counted rather than dropped silently. TSV columns that match no field are
  listed once per file.
- **Unconvertible cells.** A TSV cell that can't be converted to its column's
  type is passed through, so the checker reports it instead of the run crashing.

**`src/pfb/importers/tsv.py`.** `_convert_array` now also reads Python-style lists
(`"['a', 'b']"`, which is what `pfb to tsv` writes). It uses `ast.literal_eval`,
so only literals are parsed and no code is run. Before, that example came back
as `["a'", "'b"]`.

**`src/pfb/exporters/tsv.py`**

- **Rows no longer shift.** Removed the block that skipped `projects.id`,
  `samples.id` and the matching `submitter_id` columns when a record didn't have
  them. Skipping a cell moved every later cell into the wrong column. LinkML
  nodes often have no project link, so this affected most rows.
- **Multivalued links.** A record with several relations to the same type used
  to keep only the last one. Now one value is written as before and several are
  written as a JSON list.
- **New warning.** When a node has two or more links to the same target type,
  the exporter now warns that it can't tell them apart (see below).

**`tests/test_linkml.py`.** Added 7 tests at the end, one per fix above.

## Known limitations (not fixed)

- **A PFB relation stores only `dst_id` and `dst_name`, not the link name.** So
  two links from one node to the same target type can't be told apart after a
  round trip. All of
  their relations come back in the first link's columns.
- **Nested value objects lose their fields on export.** Classes with no
  identifier (`Quantity`, `TimePoint`, ...) are stored inline, and their fields
  don't come back out as columns.
- **The TSV path doesn't read link columns in plain LinkML form**, such as
  `associated_participant` (only `<link>.id`). The synthetic TSV generator
  leaves out link and multivalued columns, so that path has no test coverage.

## Tests

Full suite: 67 passed, 16 failed, 3 errors. Every failure and error comes from
one of two things:

- `tests/schema/kf_schema.yaml` isn't in the repo, so the `kf_*`, `from_linkml_kf_*`
  and TSV-link tests can't find it;
- `linkml` (which provides `linkml.validator`) isn't a dependency, so the datagen
  tests can't import it.

## Quick Notes for Kyle

1. No `tests/schema/kf_schema.yaml` present. Failing tests but didn't effect BDCHM stuff
2. Is your `gen3_definitions.py` different from the one rebuilt here?
3. `feat/linkml-no-gen3-compiler` is also missing its importer module. Is that
   branch replacing this one?
