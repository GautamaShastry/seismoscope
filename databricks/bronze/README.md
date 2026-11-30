# Bronze snapshot import

The DBX-001 loader takes one committed manifest URI relative to an immutable source root. It verifies the manifest and referenced raw files before it runs SQL. The target is the `bronze` schema in an existing Unity Catalog catalog. Run imports through a single coordinator for that schema.

## Run in an existing Free Edition workspace

1. Use a small synthetic snapshot for the smoke test. Upload the selected manifest and its referenced raw objects to a private Unity Catalog volume. Keep the paths under `control/committed/` and `landing/` intact. For a reconciliation report, include its `control/reconciliation/committed/` path, exact lookup files, and the linked scan manifests and raw partitions. [Databricks volume upload guide](https://docs.databricks.com/aws/en/volumes/volume-files)
2. Use an existing catalog and `bronze` schema where the notebook can read the volume and create, read, and modify both private target tables. Build the project wheel and its pinned dependencies locally with `python -m pip wheel . --wheel-dir PATH_TO_WHEELHOUSE`. Upload the wheelhouse to a private volume directory that the notebook can read.
3. In a Free Edition Python notebook, install the project from the uploaded wheelhouse. Replace the example catalog, schema, volume, and directory names with the ones used for the upload.

   ```python
   %pip install --no-index --find-links /Volumes/catalog/schema/files/wheelhouse seismoscope==0.1.0
   ```

   Run `dbutils.library.restartPython()` in a separate cell after installing. [Databricks notebook library guide](https://docs.databricks.com/aws/en/libraries/notebooks-python-libraries)

4. Run the loader in a Python cell. Pass the root containing the uploaded `control/` and `landing/` directories. The sample ID is a placeholder for the actual committed batch ID.

   ```python
   from pathlib import Path

   from seismoscope_bronze.delta import load_delta_batch

   root = Path("/Volumes/catalog/schema/files/synthetic-snapshot")
   manifest = "control/committed/0123456789abcdef0123456789abcdef.json"
   first = load_delta_batch(spark, root, manifest, catalog="catalog")
   replay = load_delta_batch(spark, root, manifest, catalog="catalog")
   assert first == replay
   assert first.expected_count == first.observed_count
   ```

## Tables and recovery

| Table | Grain | Contents |
|---|---|---|
| `bronze.raw_events` | `run_id, partition_id, row_index` | Exact UTF-8 feature object, its SHA-256, the immutable file path and SHA-256, nullable source event ID and UTC update timestamp, and UTC retrieval time. The zero-based row index is the position in the source array. |
| `bronze.ingestion_audit` | `batch_id` | Committed URI and SHA-256, mode, status, time, coverage, expected and observed counts, and each raw file's size, type of response, SHA-256, and feature count. |

Standard snapshots use the manifest batch ID as the run ID. Reconciliation reports use their run ID as the audit batch ID and assign each exact lookup file a deterministic partition ID. Linked bulk scans have their own committed batch IDs and are imported separately. The report audit keeps linked scan manifest digests and zero-observation detail responses, including HTTP 204, 404, and 409. The committed report remains the reference for deletion and alias evidence.

Advance downstream processing only for runs with a matching complete `ingestion_audit` row. The loader inserts observations, compares their contents and multiplicity with the verified source, then inserts the audit. An interruption between the two Delta transactions can leave rows awaiting audit. Re-running the same committed manifest checks existing rows and completes a recoverable write. A conflicting audit, duplicate row, or incomplete audited run raises an error.

The loader stages a full batch in driver memory. Keep Free Edition validation batches small and preserve immutable source paths between retries. Local tests exercise replay and rejection. The [Free Edition smoke run](../../tickets/evidence/DBX-003.md#databricks-free-edition-smoke) verified a Delta write and replay with one synthetic observation.
