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

    def test_dashboard_data_prunes_unindexed_row_already_in_files(self):
        from librarymanager_core import dashboard_data

        video = self.incoming / "already_in_stash.mp4"
        video.write_bytes(b"OK")
        conn = connect(self.db_path)
        try:
            conn.execute(
                """INSERT INTO files(file_id, scene_id, path, basename, size, duration, exists_on_disk, first_seen_at, last_seen_at)
                   VALUES ('f1', '6666', ?, ?, 2, 10.0, 1, '2026-11-29T20:22:34+00:00', '2026-11-29T20:22:34+00:00')""",
                (str(video), video.name),
            )
            conn.execute(
                """INSERT INTO unindexed_external_media(path, basename, size, discovered_at, ignored)
                   VALUES (?, ?, 2, '2026-11-29T20:21:07+00:00', 0)""",
                (str(video), video.name),
            )
            conn.commit()
        finally:
            conn.close()

        dash = dashboard_data(self.db_path)
        self.assertEqual(dash["unindexed_media"], [])
        conn = connect(self.db_path)
        try:
            rem = conn.execute("SELECT COUNT(*) FROM unindexed_external_media").fetchone()[0]
        finally:
            conn.close()
        self.assertEqual(rem, 0)

    def test_add_unindexed_media_clears_row_promptly_without_blocking_on_metadata_generate(self):
        from librarymanager.services import manual_sync as ms

        video = self.incoming / "fast_add.mp4"
        video.write_bytes(b"SAMPLE")
        conn = connect(self.db_path)
        try:
            conn.execute(
                """INSERT INTO unindexed_external_media(path, basename, size, discovered_at, ignored)
                   VALUES (?, ?, 6, '2026-11-29T20:21:07+00:00', 0)""",
                (str(video), video.name),
            )
            conn.commit()
        finally:
            conn.close()

        mock_stash = MagicMock()
        mock_stash.metadata_scan.return_value = "job-scan-1"
        mock_stash.wait_for_job.return_value = True

        def fake_gql(query, variables=None):
            if "findScenes" in query or "FindScene" in query:
                return {
                    "findScenes": {
                        "scenes": [{
                            "id": "6666",
                            "title": "",
                            "files": [{"id": "f6666", "path": str(video), "basename": video.name, "size": 6, "duration": 10.0, "fingerprints": []}],
                        }]
                    }
                }
            if "metadataGenerate" in query:
                return {"metadataGenerate": "job-gen-1"}
            return {}

        mock_stash.call_GQL.side_effect = fake_gql

        res = ms.add_unindexed_media_file(
            self.db_path,
            mock_stash,
            str(video),
            config={"macNotifications": False, "generateContactSheets": False},
        )
        self.assertEqual(res["status"], "ok")
        self.assertEqual(res["scene_id"], "6666")
        # wait_for_job should only block on metadata_scan, not on async metadataGenerate
        self.assertEqual(mock_stash.wait_for_job.call_count, 1)
        self.assertEqual(ms.get_unindexed_external_media(self.db_path), [])


if __name__ == "__main__":
    unittest.main()
