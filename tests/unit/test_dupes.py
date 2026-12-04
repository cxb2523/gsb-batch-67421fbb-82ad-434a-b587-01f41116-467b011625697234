import os
import unittest
from unittest import mock

from tests.unit import _stubs  # noqa: F401
from libgrabsite.dupes import DupesInMemory


class DupesInMemoryTests(unittest.TestCase):
    def test_unknown_digest_returns_none(self):
        self.assertIsNone(DupesInMemory().get_old_url(b"abc"))

    def test_set_then_get(self):
        db = DupesInMemory()
        db.set_old_url(b"abc", "http://example.com/a")
        self.assertEqual(db.get_old_url(b"abc"), "http://example.com/a")

    def test_overwrite(self):
        db = DupesInMemory()
        db.set_old_url(b"abc", "http://example.com/a")
        db.set_old_url(b"abc", "http://example.com/b")
        self.assertEqual(db.get_old_url(b"abc"), "http://example.com/b")

    def test_digests_are_independent(self):
        db = DupesInMemory()
        db.set_old_url(b"a", "u1")
        db.set_old_url(b"b", "u2")
        self.assertEqual(db.get_old_url(b"a"), "u1")
        self.assertEqual(db.get_old_url(b"b"), "u2")


try:
    import lmdb  # noqa: F401
except ImportError:
    lmdb = None


@unittest.skipIf(lmdb is None, "lmdb not installed")
class DupesOnDiskTests(unittest.TestCase):
    def test_roundtrip(self):
        import tempfile
        from libgrabsite.dupes import DupesOnDisk

        with tempfile.TemporaryDirectory() as d:
            db = DupesOnDisk(d)
            self.assertIsNone(db.get_old_url(b"k"))
            db.set_old_url(b"k", "http://example.com/é")
            self.assertEqual(db.get_old_url(b"k"), "http://example.com/é")
            db.close()

    def test_existing_file_path_opens_as_single_file_env(self):
        import os
        import tempfile
        from libgrabsite.dupes import DupesOnDisk

        with tempfile.TemporaryDirectory() as d:
            path = os.path.join(d, "dupes.lmdb")
            db = DupesOnDisk(path)  # path does not exist yet: directory env
            db.set_old_url(b"k", "u")
            db.close()

            file_path = os.path.join(d, "single.lmdb")
            import lmdb as _lmdb

            _lmdb.open(file_path, subdir=False).close()
            self.assertTrue(os.path.isfile(file_path))
            db2 = DupesOnDisk(file_path)
            db2.set_old_url(b"a", "http://x")
            self.assertEqual(db2.get_old_url(b"a"), "http://x")
            db2.close()

    def test_reopen_existing_directory_keeps_data(self):
        import tempfile
        from libgrabsite.dupes import DupesOnDisk

        with tempfile.TemporaryDirectory() as d:
            db = DupesOnDisk(d)
            db.set_old_url(b"k", "u")
            db.close()
            db2 = DupesOnDisk(d)
            self.assertEqual(db2.get_old_url(b"k"), "u")
            db2.close()


if __name__ == "__main__":
    unittest.main()


class DupesOnDiskCloseTests(unittest.TestCase):
    def test_close_closes_the_lmdb_environment(self):
        from libgrabsite.dupes import DupesOnDisk

        db = DupesOnDisk.__new__(DupesOnDisk)
        db._env = mock.Mock()
        env = db._env
        db.close()
        env.close.assert_called_once_with()
        self.assertIsNone(db._env)


@unittest.skipIf(lmdb is None, "lmdb not installed")
class DupesOnDiskLifecycleTests(unittest.TestCase):
    def setUp(self):
        import tempfile

        self._tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self._tmp.cleanup)
        self.path = os.path.join(self._tmp.name, "dupes_db")

    def _make_db(self, records=()):
        from libgrabsite.dupes import DupesOnDisk

        db = DupesOnDisk(self.path)
        for digest, url in records:
            db.set_old_url(digest, url)
        return db

    def _corrupt_db(self):
        # Overwrite the meta pages of data.mdb so lmdb.open fails with
        # MDB_INVALID, like a power loss with fsync disabled can.
        with open(os.path.join(self.path, "data.mdb"), "r+b") as f:
            f.write(b"\x00" * 4096)

    def _backups(self):
        import glob

        return glob.glob(glob.escape(self.path) + ".corrupt-*")

    def test_healthy_db_is_preserved(self):
        from libgrabsite.dupes import DupesOnDisk

        self._make_db([(b"digest1", "http://example.com/1")]).close()

        db = DupesOnDisk(self.path)
        self.addCleanup(db.close)
        # Existing dedupe records survive a resume untouched.
        self.assertEqual(db.get_old_url(b"digest1"), "http://example.com/1")
        self.assertEqual(self._backups(), [])

    def test_corrupt_db_is_moved_aside_and_rebuilt(self):
        from libgrabsite.dupes import DupesOnDisk

        self._make_db([(b"digest1", "http://example.com/1")]).close()
        self._corrupt_db()

        with self.assertLogs("libgrabsite.dupes", level="WARNING") as logs:
            db = DupesOnDisk(self.path)
        self.addCleanup(db.close)

        # The corrupt db was moved to a timestamped backup, not deleted.
        backups = self._backups()
        self.assertEqual(len(backups), 1)
        self.assertTrue(os.path.exists(os.path.join(backups[0], "data.mdb")))
        self.assertTrue(any("moved it to" in line for line in logs.output))

        # The rebuilt db is empty: old dedupe records are gone.
        self.assertIsNone(db.get_old_url(b"digest1"))

        # New digests written this run are immediately readable.
        db.set_old_url(b"digest2", "http://example.com/2")
        self.assertEqual(db.get_old_url(b"digest2"), "http://example.com/2")

    def test_close_is_idempotent(self):
        db = self._make_db()
        db.close()
        db.close()

    def test_access_after_close_fails(self):
        db = self._make_db([(b"digest1", "http://example.com/1")])
        db.close()
        with self.assertRaises(RuntimeError):
            db.get_old_url(b"digest1")
        with self.assertRaises(RuntimeError):
            db.set_old_url(b"digest2", "http://example.com/2")
