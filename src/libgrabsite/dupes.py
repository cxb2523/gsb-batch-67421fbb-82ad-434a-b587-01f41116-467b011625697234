"""
Duplicate page content database.
"""

import datetime
import logging
import os
import shutil

logger = logging.getLogger(__name__)


def _open_env(filename):
    """Open the LMDB environment, shrinking map_size until it fits.

    Raises the last error if no map_size worked.
    """
    import lmdb

    last_error = None
    # lmdb creates a directory by default; if the path is an existing
    # file, open it as a single-file environment instead of failing.
    subdir = not os.path.isfile(filename)
    # Try 1TB, 2GB, 1GB, 512MB, 256MB, 128MB, then give up.
    # "Must be <2GB on 32-bit" https://lmdb.readthedocs.org/en/release/
    # but sometimes needs to be even lower.
    for map_size in (
        1024**4,
        2**31 - 1,
        2**30 - 1,
        2**29 - 1,
        2**28 - 1,
        2**27 - 1,
    ):
        try:
            env = lmdb.open(
                filename,
                subdir=subdir,
                # Can't use writemap=True on OS X because it does not fully support sparse files
                # https://acid.readthedocs.org/en/latest/engines.html
                #
                # Don't use writemap=True elsewhere to avoid creating enormous sparse files
                # that will inevitably get copied without hole-skipping and fill up a disk.
                writemap=False,
                sync=False,
                metasync=False,
                # http://lmdb.readthedocs.org/en/release/#lmdb.Environment
                map_size=map_size,
            )
        except (OverflowError, lmdb.MemoryError, lmdb.Error) as e:
            last_error = e
        else:
            logger.info("Created lmdb db with map_size=%s", map_size)
            return env
    raise last_error


def _move_aside(filename):
    """Move a corrupt db to a timestamped backup path; return the backup path."""
    timestamp = datetime.datetime.now().strftime("%Y%m%d-%H%M%S")
    backup = "{}.corrupt-{}".format(filename, timestamp)
    n = 1
    while os.path.lexists(backup):
        backup = "{}.corrupt-{}.{}".format(filename, timestamp, n)
        n += 1
    shutil.move(filename, backup)
    return backup


class DupesOnDisk:
    _closed = False

    def __init__(self, filename):
        import lmdb

        try:
            self._env = _open_env(filename)
        except (OverflowError, lmdb.MemoryError):
            # A map_size problem, not corruption; a fresh db would fail
            # the same way, so don't touch the existing one.
            raise
        except lmdb.Error as e:
            # The db cannot be opened, most likely because a power loss or
            # kernel crash corrupted it (fsync is disabled for speed).
            # Move it aside and start over with an empty db so that a
            # --resume can continue instead of dying here.
            backup = _move_aside(filename)
            logger.warning(
                "Could not open dupes db %s (%s); moved it to %s and created "
                "a new empty db. Dedupe starts from scratch; previously seen "
                "pages may be fetched again.",
                filename,
                e,
                backup,
            )
            self._env = _open_env(filename)

    def close(self):
        """Close the LMDB environment. Calling it again does nothing."""
        if not self._closed:
            self._closed = True
            self._env.close()
            self._env = None

    def _require_open(self):
        if self._closed:
            raise RuntimeError("dupes db is closed")

    def get_old_url(self, digest):
        self._require_open()
        with self._env.begin() as txn:
            maybe_url = txn.get(digest)
            if maybe_url is None:
                return maybe_url
            return maybe_url.decode("utf-8")

    def set_old_url(self, digest, url):
        self._require_open()
        with self._env.begin(write=True) as txn:
            return txn.put(digest, url.encode("utf-8"))


class DupesInMemory:
    def __init__(self):
        self._digests = {}

    def get_old_url(self, digest):
        return self._digests.get(digest)

    def set_old_url(self, digest, url):
        self._digests[digest] = url
