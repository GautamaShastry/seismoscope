import json
import os
import threading
import unittest
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

from ingestion.storage.base import ObjectExistsError, StorageError, VersionConflictError
from ingestion.storage.local import LocalStorage


class LocalStorageTests(unittest.TestCase):
    def setUp(self) -> None:
        root = TemporaryDirectory()
        self.addCleanup(root.cleanup)
        self.root = Path(root.name)
        self.store = LocalStorage(self.root)

    def test_put_once_preserves_bytes_and_refuses_overwrite(self) -> None:
        key = "landing/usgs/raw.geojson"
        raw = b'  {\n  "label": "caf\xc3\xa9"\n}\n'
        self.store.put_once(key, raw)
        with self.assertRaises(ObjectExistsError):
            self.store.put_once(key, b"different")
        self.assertEqual(self.store.read(key), raw)
        self.assertEqual((self.root / key).read_bytes(), raw)
        self.assertEqual(self.store.list("landing/usgs/"), [key])

    def test_failed_publication_cannot_expose_staged_bytes(self) -> None:
        key = "landing/raw.geojson"
        with (
            patch("ingestion.storage.local.os.link", side_effect=OSError("simulated I/O failure")),
            self.assertRaises(StorageError),
        ):
            self.store.put_once(key, b"payload")
        self.assertEqual(self.store.list(), [])
        with self.assertRaises(FileNotFoundError):
            self.store.read(key)

    def test_compare_and_set_rejects_stale_revision_even_after_identical_update(self) -> None:
        key = "control/checkpoint.json"
        first = self.store.compare_and_set(key, None, {"count": 1})
        second = self.store.compare_and_set(key, first, {"count": 1})
        self.assertNotEqual(first, second)
        with self.assertRaises(VersionConflictError):
            self.store.compare_and_set(key, first, {"count": 2})
        with self.assertRaises(VersionConflictError):
            self.store.compare_and_set(key, None, {"count": 2})
        self.assertEqual(json.loads(self.store.read(key)), {"count": 1, "version": second})

    def test_compare_and_set_does_not_replace_immutable_json(self) -> None:
        key = "control/committed/a.json"
        version = "0123456789abcdef0123456789abcdef"
        immutable = json.dumps({"status": "complete", "version": version}).encode()
        self.store.put_once(key, immutable)
        for expected in (None, "old", version):
            with self.assertRaises(VersionConflictError):
                self.store.compare_and_set(key, expected, {"status": "different"})
        self.assertEqual(self.store.read(key), immutable)

    def test_create_only_write_cannot_create_a_mutable_control_document(self) -> None:
        key = "control/checkpoint.json"
        with self.assertRaises(StorageError):
            self.store.put_once(key, b'{"version":"0123456789abcdef0123456789abcdef"}')
        self.store.compare_and_set(key, None, {"count": 1})

    @unittest.skipUnless(os.name == "nt", "Windows replacement needs the reader's handle closed")
    def test_checkpoints_remain_replaceable_with_a_concurrent_adapter_reader(self) -> None:
        key = "control/checkpoint.json"
        version = self.store.compare_and_set(key, None, {"count": 1})
        reader_open = threading.Event()
        release_reader = threading.Event()
        original_read = Path.read_bytes

        def delayed_read(path: Path) -> bytes:
            if not reader_open.is_set() and path == self.root / key:
                with path.open("rb") as handle:
                    reader_open.set()
                    if not release_reader.wait(8):
                        raise RuntimeError("reader not released")
                    return handle.read()
            return original_read(path)

        with patch.object(Path, "read_bytes", delayed_read), ThreadPoolExecutor(max_workers=2) as pool:
            reader = pool.submit(self.store.read, key)
            try:
                self.assertTrue(reader_open.wait(5))
                writer = pool.submit(LocalStorage(self.root).compare_and_set, key, version, {"count": 2})
                with self.assertRaises(TimeoutError):
                    writer.result(timeout=0.5)
            finally:
                release_reader.set()
            self.assertEqual(json.loads(reader.result(timeout=5))["count"], 1)
            committed_version = writer.result(timeout=5)
            self.assertEqual(json.loads(self.store.read(key))["version"], committed_version)

    def test_concurrent_compare_and_set_allows_exactly_one_writer(self) -> None:
        key = "control/checkpoint.json"
        version = self.store.compare_and_set(key, None, {"value": 0})
        ready = threading.Barrier(2)

        def update(value: int) -> str | None:
            store = LocalStorage(self.root)
            ready.wait()
            try:
                return store.compare_and_set(key, version, {"value": value})
            except VersionConflictError:
                return None

        with ThreadPoolExecutor(max_workers=2) as pool:
            results = list(pool.map(update, [1, 2]))
        saved = json.loads(self.store.read(key))
        self.assertIn(saved["value"], (1, 2))
        self.assertCountEqual(results, [None, saved["version"]])

    def test_concurrent_put_once_allows_exactly_one_writer(self) -> None:
        key = "landing/raw.geojson"
        ready = threading.Barrier(2)

        def create(payload: bytes) -> bytes | None:
            ready.wait()
            try:
                LocalStorage(self.root).put_once(key, payload)
                return payload
            except ObjectExistsError:
                return None

        with ThreadPoolExecutor(max_workers=2) as pool:
            results = list(pool.map(create, [b"first", b"second"]))
        self.assertCountEqual(results, [None, self.store.read(key)])

    def test_keys_cannot_escape_storage_root_or_alias_windows_devices(self) -> None:
        for key in (
            "../escape",
            "/absolute",
            "x/../escape",
            "x\\escape",
            "x:file",
            "x//file",
            "aux.txt",
            ".storage-private/x",
            "x.",
        ):
            with self.subTest(key=key), self.assertRaises(StorageError):
                self.store.put_once(key, b"bad")
        self.assertEqual(self.store.list(), [])

    def test_listing_skips_unrelated_files_and_private_staging(self) -> None:
        self.store.put_once("landing/raw.geojson", b"old")
        (self.root / "landing" / ".unrelated").write_bytes(b"other")
        (self.root / ".storage-private" / "orphan").write_bytes(b"staging")
        self.assertEqual(self.store.list("landing/"), ["landing/raw.geojson"])
        self.assertEqual(self.store.list(), ["landing/raw.geojson"])

    def test_failed_compare_and_set_keeps_previous_document(self) -> None:
        key = "control/checkpoint.json"
        version = self.store.compare_and_set(key, None, {"count": 1})
        with patch.object(os, "replace", side_effect=OSError("simulated I/O failure")), self.assertRaises(StorageError):
            self.store.compare_and_set(key, version, {"count": 2})
        self.assertEqual(json.loads(self.store.read(key)), {"count": 1, "version": version})
