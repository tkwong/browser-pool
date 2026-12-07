#!/usr/bin/env python3
"""Offline release-save regressions; synthetic store, no background threads/network.

uv run --with httpx --with fastapi --with 'pydantic>=2.9,<3' \
    python tests/test_release_save_failure.py
"""

import copy
import importlib.util
import io
import json
import os
from pathlib import Path
import stat
import tempfile
import threading
import unittest
from unittest.mock import patch

from fastapi.testclient import TestClient


REPO = Path(__file__).resolve().parents[1]
SPEC = importlib.util.spec_from_file_location("allocator_release_save_test", REPO / "allocator/main.py")
main = importlib.util.module_from_spec(SPEC)
# Import must not inherit credentials/config or launch the real reaper/GC loops.
with tempfile.TemporaryDirectory(prefix="release-save-import-") as directory:
    with patch.dict(os.environ, {
        "POOL_PODS": "synthetic-native-1",
        "PROFILES_DIR": directory,
        "AUDIT_LOG_PATH": str(Path(directory) / "audit.jsonl"),
        "ALLOCATOR_SERVICE_TOKEN": "",
        "QUICK_TUNNEL_ENABLED": "false",
        "EPHEMERAL_ONLY_IDENTITIES": "",
        "WIPE_QUARANTINE": "true",
    }, clear=True), patch.object(threading.Thread, "start"):
        SPEC.loader.exec_module(main)


class FailingWrite:
    """Simulate a partial write: atomic replacement must protect the old file."""

    def __init__(self, file):
        self.file = file

    def __getattr__(self, name):
        return getattr(self.file, name)

    def __enter__(self):
        return self

    def __exit__(self, *args):
        return self.file.__exit__(*args)

    def write(self, data):
        self.file.write(data[:3])
        raise OSError("synthetic disk full after partial write")


class ReleaseSaveFailureTests(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory(prefix="release-save-test-")
        self.addCleanup(temporary.cleanup)
        self.store = Path(temporary.name)
        self.addCleanup(patch.stopall)
        patch.object(main, "PROFILES_DIR", self.store).start()
        self.pod = "synthetic-native-1"
        self.lease_id = "synthetic-lease"
        self.old_state = {
            "lease_id": self.lease_id,
            "leased_at": main._now() - main.timedelta(seconds=12),
            "expires_at": main._now() + main.timedelta(seconds=90),
            "quota_key": "synthetic-owner.access",
            "tunnel_proc": "synthetic-tunnel",
            "extends": 3,
        }
        self.original_state = copy.deepcopy(self.old_state)
        with main._lock:
            main._state.clear()
            main._state[self.pod] = self.old_state
            main._lease_to_pod.clear()
            main._lease_to_pod[self.lease_id] = self.pod
            main._reaping.clear()
            main._dirty.clear()
        self.snapshot = patch.object(main, "_snapshot_profile_from_pod", return_value=(b"new-synthetic-tar", {"paths": [], "sha256": "synthetic"})).start()
        self.dump = patch.object(main, "_dump_profile_from_pod", return_value={"cookies": [], "origins": [], "marker": "new-synthetic-json"}).start()
        self.wiper = patch.object(main, "_wipe_pod_profile", return_value=True).start()
        self.trash = patch.object(main, "_bin_profile_before_wipe", return_value="synthetic-trash").start()
        self.tunnel = patch.object(main, "_kill_quick_tunnel").start()
        self.tabs = patch.object(main, "_sidecar_tabs", return_value=[]).start()
        self.audit = patch.object(main, "_audit").start()
        patch.object(main, "_sidecar_viewers", return_value=0).start()
        self.dirty = patch.object(main, "_mark_dirty", wraps=main._mark_dirty).start()
        self.client = TestClient(main.app)
        self.addCleanup(self.client.close)

    def release(self, mode="tar", name="saved"):
        body = {"lease_id": self.lease_id, "save_as": name}
        if mode == "json":
            body["save_domain_filter"] = "synthetic.invalid"
        return self.client.post("/release", json=body)

    def assert_preserved(self, response):
        self.assertEqual(response.status_code, 409, response.text)
        detail = response.json()["detail"]
        self.assertEqual(detail["error"], "profile_save_failed")
        self.assertIs(detail["lease_preserved"], True)
        with main._lock:
            self.assertIs(main._state[self.pod], self.old_state)
            self.assertEqual(main._state[self.pod], self.original_state)
            self.assertEqual(main._lease_to_pod, {self.lease_id: self.pod})
            self.assertEqual(main._reaping, set())
            self.assertEqual(main._dirty, {})
        for method in (self.wiper, self.trash, self.tunnel, self.tabs, self.dirty, self.audit):
            method.assert_not_called()
        main._retry_dirty_pods()
        self.wiper.assert_not_called()

    def assert_success(self, mode):
        response = self.release(mode)
        self.assertEqual(response.status_code, 200, response.text)
        self.assertTrue(response.json()["released"])
        self.assertEqual(response.json()["saved_format"], mode)
        path = self.store / ("saved.tar.gz" if mode == "tar" else "saved.json")
        self.assertEqual(stat.S_IMODE(path.stat().st_mode), 0o600)
        if mode == "tar":
            self.assertEqual(path.read_bytes(), b"new-synthetic-tar")
        else:
            self.assertEqual(json.loads(path.read_text())["marker"], "new-synthetic-json")
        self.assertIsNone(main._state[self.pod])
        self.assertEqual(main._lease_to_pod, {})
        self.assertEqual(main._reaping, set())
        self.assertEqual(main._dirty, {})
        self.wiper.assert_called_once_with(self.pod)
        self.tunnel.assert_called_once_with(self.old_state)
        self.dirty.assert_not_called()
        self.assertEqual(sorted(p.name for p in self.store.iterdir()), [path.name])

    def test_successful_commit_does_not_unlink_the_already_moved_temporary_path(self):
        (self.store / 'saved.tar.gz').write_bytes(b'previous-synthetic-tar')
        real_unlink = Path.unlink

        def fail_redundant_cleanup(path, *args, **kwargs):
            if path.parent == self.store and path.name.endswith('.tmp'):
                raise OSError('synthetic post-commit cleanup error')
            return real_unlink(path, *args, **kwargs)

        with patch.object(Path, 'unlink', fail_redundant_cleanup):
            self.assert_success('tar')

    def test_store_unavailable_both_formats_then_retry(self):
        for mode in ("tar", "json"):
            with self.subTest(mode=mode):
                with patch.object(main, "_profiles_enabled", return_value=False):
                    self.assert_preserved(self.release(mode))
                self.snapshot.assert_not_called()
                self.dump.assert_not_called()
        self.assert_success("tar")

    def test_readonly_store_both_formats(self):
        real_open = io.open

        def readonly(file, *args, **kwargs):
            if isinstance(file, (str, bytes, os.PathLike)) and str(file).startswith(str(self.store)):
                raise PermissionError("synthetic read-only profile store")
            return real_open(file, *args, **kwargs)

        for mode in ("tar", "json"):
            with self.subTest(mode=mode), patch("io.open", side_effect=readonly):
                self.assert_preserved(self.release(mode))
        self.assertEqual(list(self.store.iterdir()), [])
        self.assert_success("json")

    def test_invalid_names_preserve_lease_without_snapshot(self):
        for mode in ("tar", "json"):
            for name in ("../escape", "bad/name", ""):
                with self.subTest(mode=mode, name=name):
                    self.assert_preserved(self.release(mode, name))
        self.snapshot.assert_not_called()
        self.dump.assert_not_called()
        self.assert_success("tar")

    def test_snapshot_or_dump_errors_preserve_lease_then_retry(self):
        for mode, mock in (("tar", self.snapshot), ("json", self.dump)):
            for error in (RuntimeError("synthetic snapshot error"), main.HTTPException(status_code=503, detail="synthetic sidecar error")):
                with self.subTest(mode=mode, error=type(error).__name__):
                    mock.side_effect = error
                    try:
                        self.assert_preserved(self.release(mode))
                    finally:
                        mock.side_effect = None
        self.assert_success("tar")

    def test_atomic_failures_keep_existing_profiles_and_remove_only_own_temp(self):
        real_open = io.open

        def partial_write(file, *args, **kwargs):
            result = real_open(file, *args, **kwargs)
            if isinstance(file, (str, bytes, os.PathLike)) and str(file).startswith(str(self.store)):
                return FailingWrite(result)
            return result

        # Both existing formats and an unrelated temp file must survive failures.
        originals = {"saved.tar.gz": b"old-synthetic-tar", "saved.json": b'{"old":true}', ".someone-elses.tmp": b"leave alone"}
        for name, content in originals.items():
            (self.store / name).write_bytes(content)
        for mode in ("tar", "json"):
            for failure in ("write", "fsync", "replace"):
                with self.subTest(mode=mode, failure=failure):
                    if failure == "write":
                        context = patch("io.open", side_effect=partial_write)
                    else:
                        context = patch.object(main.os, failure, side_effect=OSError("synthetic " + failure + " failure"))
                    with context:
                        self.assert_preserved(self.release(mode))
                    self.assertEqual({p.name: p.read_bytes() for p in self.store.iterdir()}, originals)

    def test_atomic_success_fsyncs_then_replaces_private_same_directory_file(self):
        synced = []
        real_fsync, real_replace = os.fsync, os.replace
        (self.store / "saved.tar.gz").write_bytes(b"old-synthetic-tar")
        (self.store / "saved.json").write_text('{"old":true}')

        def sync(fd):
            self.assertEqual(stat.S_IMODE(os.fstat(fd).st_mode), 0o600)
            synced.append(fd)
            return real_fsync(fd)

        def replace(source, target):
            source, target = Path(source), Path(target)
            self.assertEqual(source.parent, target.parent)
            self.assertNotEqual(source, target)
            self.assertEqual(source.read_bytes(), b"new-synthetic-tar")
            self.assertEqual(target.read_bytes(), b"old-synthetic-tar")
            self.assertTrue(synced)
            return real_replace(source, target)

        with patch.object(main.os, "fsync", side_effect=sync) as fsync, patch.object(main.os, "replace", side_effect=replace) as replace_mock:
            self.assert_success("tar")
            fsync.assert_called_once()
            replace_mock.assert_called_once()
        self.assertFalse((self.store / "saved.json").exists())

    def test_stale_json_unlink_failure_does_not_fail_committed_tar_save(self):
        tar = self.store / "saved.tar.gz"
        stale = self.store / "saved.json"
        tar.write_bytes(b"old-synthetic-tar")
        stale.write_bytes(b'{"old":true}')
        real_unlink = Path.unlink

        def deny_stale(path, *args, **kwargs):
            if path == stale:
                raise PermissionError("synthetic stale JSON cleanup denied")
            return real_unlink(path, *args, **kwargs)

        with patch.object(Path, "unlink", deny_stale), patch.object(main.log, "warning") as warning:
            response = self.release("tar")
        self.assertEqual(response.status_code, 200, response.text)
        self.assertTrue(response.json()["released"])
        self.assertEqual(response.json()["saved_format"], "tar")
        self.assertEqual(response.json()["saved_to"], str(tar))
        self.assertEqual(tar.read_bytes(), b"new-synthetic-tar")
        self.assertEqual(stale.read_bytes(), b'{"old":true}')
        self.assertEqual(stat.S_IMODE(tar.stat().st_mode), 0o600)
        self.assertEqual(sorted(p.name for p in self.store.iterdir()), ["saved.json", "saved.tar.gz"])
        warning.assert_called_once()
        self.wiper.assert_called_once_with(self.pod)
        self.tunnel.assert_called_once_with(self.old_state)
        self.trash.assert_not_called()
        self.dirty.assert_not_called()
        self.assertIsNone(main._state[self.pod])
        self.assertEqual(main._lease_to_pod, {})
        self.assertEqual(main._reaping, set())
        self.assertEqual(main._dirty, {})

    def test_invalid_logging_metadata_fails_before_replacing_either_format(self):
        originals = {"saved.tar.gz": b"old-synthetic-tar", "saved.json": b'{"old":true}'}
        for name, content in originals.items():
            (self.store / name).write_bytes(content)
        cases = (
            ("tar", {"sha256": "synthetic", "paths": None}),
            ("tar", {"sha256": None, "paths": []}),
            ("json", {"cookies": None, "origins": []}),
            ("json", {"cookies": [], "origins": None}),
        )
        for mode, metadata in cases:
            with self.subTest(mode=mode, metadata=metadata):
                if mode == "tar":
                    self.snapshot.return_value = (b"new-synthetic-tar", metadata)
                else:
                    self.dump.return_value = metadata
                self.assert_preserved(self.release(mode))
                self.assertEqual({p.name: p.read_bytes() for p in self.store.iterdir()}, originals)

    def test_normal_release_without_save_keeps_existing_behavior(self):
        response = self.client.post("/release", json={"lease_id": self.lease_id})
        self.assertEqual(response.status_code, 200)
        self.snapshot.assert_not_called()
        self.dump.assert_not_called()
        self.wiper.assert_called_once_with(self.pod)
        self.trash.assert_called_once()
        self.tunnel.assert_called_once_with(self.old_state)
        self.assertEqual(main._lease_to_pod, {})
        self.assertIsNone(main._state[self.pod])
        self.assertEqual(main._reaping, set())
        self.assertEqual(main._dirty, {})


if __name__ == "__main__":
    unittest.main(verbosity=2)
