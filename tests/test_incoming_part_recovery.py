import tempfile
import time
import unittest
from pathlib import Path
from unittest.mock import MagicMock

from librarymanager_core import connect
from librarymanager_monitor import CompletedDownloadWorker


class IncomingPartRecoveryTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.root = Path(self.tmp.name).resolve()
        self.incoming = self.root / "New"
        self.incoming.mkdir(parents=True, exist_ok=True)
        self.db_path = self.root / "librarymanager.sqlite3"
        connect(self.db_path).close()
        self.stash = MagicMock()
        self.stash.find_plugin_config.return_value = {"_libraryRoots": [str(self.root)]}

    def tearDown(self):
        self.tmp.cleanup()

    def _insert_downloading_part(self, part_path: Path, size: int = 1234):
        conn = connect(self.db_path)
        try:
            conn.execute(
                """INSERT INTO incoming_files(
                       path, first_seen_at, last_checked_at, size, modified_ns,
                       stable_since, settle_seconds, status, attempts, scan_job_id, detail
                   ) VALUES (?,?,?,?,?,?,?,?,?,?,?)""",
                (
                    str(part_path),
                    "2026-11-29T17:20:26+00:00",
                    "2026-11-29T17:20:27+00:00",
                    size,
                    0,
                    time.time(),
                    300,
                    "downloading",
                    0,
                    None,
                    "Incoming download in progress",
                ),
            )
            conn.commit()
        finally:
            conn.close()

    def test_restore_candidates_marks_completed_part_moved_and_queues_promoted_video(self):
        final_video = self.incoming / "sample_video.mp4"
        part_file = self.incoming / "sample_video.mp4.part"
        # Simulate .mp4.part promoted to .mp4 while watcher was down
        final_video.write_bytes(b"VIDEO_BYTES")
        self._insert_downloading_part(part_file)

        worker = CompletedDownloadWorker(
            self.db_path,
            self.stash,
            str(self.incoming),
            True,
            300,
            False,
            incoming_folders=[str(self.incoming)],
            library_roots=[str(self.root)],
            track_temporary_downloads=True,
        )

        self.assertIn(str(final_video), worker.candidates)
        conn = connect(self.db_path)
        try:
            part_row = conn.execute(
                "SELECT status FROM incoming_files WHERE path=?", (str(part_file),)
            ).fetchone()
            vid_row = conn.execute(
                "SELECT status, size FROM incoming_files WHERE path=?", (str(final_video),)
            ).fetchone()
        finally:
            conn.close()

        self.assertIsNotNone(part_row)
        self.assertEqual(part_row["status"], "moved")
        self.assertIsNotNone(vid_row)
        self.assertEqual(vid_row["status"], "waiting")
        self.assertEqual(vid_row["size"], len(b"VIDEO_BYTES"))

    def test_restore_candidates_marks_vanished_part_gone_when_parent_dir_exists(self):
        part_file = self.incoming / "aborted_video.mp4.part"
        self._insert_downloading_part(part_file)

        CompletedDownloadWorker(
            self.db_path,
            self.stash,
            str(self.incoming),
            True,
            300,
            False,
            incoming_folders=[str(self.incoming)],
            library_roots=[str(self.root)],
            track_temporary_downloads=True,
        )

        conn = connect(self.db_path)
        try:
            part_row = conn.execute(
                "SELECT status FROM incoming_files WHERE path=?", (str(part_file),)
            ).fetchone()
        finally:
            conn.close()

        self.assertIsNotNone(part_row)
        self.assertEqual(part_row["status"], "gone")


if __name__ == "__main__":
    unittest.main()
