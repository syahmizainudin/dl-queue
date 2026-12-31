"""Tests for the download queue, against a local HTTP server (never a real URL)."""

import errno
import json
import tempfile
import threading
import time
import unittest
from pathlib import Path
from unittest import mock

from helpers import FileServer

from dlqueue import download, space
from dlqueue.basequeue import CANCELLED, DONE, FAILED, QUEUED, BaseQueue
from dlqueue.download import Auth, DownloadQueue, Lane, TryLater, disposition_name, safe_name

KEY = FileServer.KEY


class DownloadTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.dir = Path(self.tmp.name)
        self.server = FileServer()
        self.queues = []

    def tearDown(self):
        for q in self.queues:
            q.shutdown()
        self.server.close()
        self.tmp.cleanup()

    def queue(self, workers=1, **kw):
        kw.setdefault("retries", 0)  # tests that want retries ask for them
        kw.setdefault("backoff", 0.01)
        q = DownloadQueue(workers=workers, timeout=10, **kw).start()
        self.queues.append(q)
        return q

    def run_one(self, path, auth=None, **kw):
        q = self.queue()
        (job,), _ = q.add([self.server.base + path], self.dir, auth, **kw)
        q.wait_idle()
        return job, q

    def files(self):
        return sorted(p.name for p in self.dir.iterdir())

    def last_request(self, prefix):
        return [r for r in self.server.requests if r["path"].startswith(prefix)][-1]

    # ---------------------------------------------------------- auth modes
    def test_bearer(self):
        job, _ = self.run_one("/secure/a.bin", Auth("bearer", KEY))
        self.assertEqual(job.state, DONE, job.message)
        self.assertEqual((self.dir / "a.bin").read_bytes(), b"data:a.bin")
        self.assertEqual(self.last_request("/secure")["headers"]["Authorization"], f"Bearer {KEY}")
        self.assertEqual(self.files(), ["a.bin"])

    def test_custom_header(self):
        job, _ = self.run_one("/secure/a.bin", Auth("header", KEY, "X-API-Key"))
        self.assertEqual(job.state, DONE, job.message)
        self.assertNotIn("Authorization", self.last_request("/secure")["headers"])

    def test_query_param_key_not_stored(self):
        job, _ = self.run_one("/secure/a.bin?x=1", Auth("query", KEY, "api_key"))
        self.assertEqual(job.state, DONE, job.message)
        req = self.last_request("/secure")
        self.assertEqual(req["query"], {"x": ["1"], "api_key": [KEY]})
        self.assertNotIn(KEY, job.url)

    def test_key_never_in_state(self):
        for auth in (Auth("bearer", KEY), Auth("header", KEY, "X-Token"), Auth("query", KEY, "k")):
            _, q = self.run_one("/secure/a.bin", auth)
            self.assertNotIn(KEY, json.dumps(q.snapshot()))
            self.assertNotIn(KEY, repr(q.jobs()))

    def test_wrong_key_fails(self):
        job, _ = self.run_one("/secure/a.bin", Auth("bearer", "wrong"))
        self.assertEqual(job.state, FAILED)
        self.assertIn("HTTP 401", job.message)
        self.assertEqual(self.files(), [])

    def test_404_fails(self):
        job, _ = self.run_one("/missing")
        self.assertEqual(job.state, FAILED)
        self.assertIn("HTTP 404", job.message)

    def test_redirect_does_not_forward_key(self):
        job, _ = self.run_one("/redirect", Auth("bearer", KEY))
        self.assertEqual(job.state, DONE, job.message)
        self.assertEqual(self.last_request("/redirect")["headers"]["Authorization"], f"Bearer {KEY}")
        landing = self.last_request("/landing")["headers"]
        self.assertNotIn("Authorization", landing)
        self.assertEqual((self.dir / "redirect").read_bytes(), b"landed")

    def test_unreachable_server_fails(self):
        q = self.queue()
        (job,), _ = q.add(["http://127.0.0.1:1/x.zip"], self.dir)
        q.wait_idle()
        self.assertEqual(job.state, FAILED)
        self.assertIn("cannot connect", job.message)

    # ---------------------------------------------------------- file names
    def test_content_disposition_is_sanitized(self):
        job, _ = self.run_one("/cd?name=../../evil%20name.zip")
        self.assertEqual(job.state, DONE, job.message)
        self.assertEqual(self.files(), ["evil name.zip"])
        self.assertFalse((self.dir.parent / "evil name.zip").exists())

    def test_rfc5987_filename(self):
        job, _ = self.run_one("/cdstar")
        self.assertEqual(job.filename, "Volé 01.zip")

    def test_existing_file_not_overwritten(self):
        (self.dir / "a.bin").write_bytes(b"mine")
        job, _ = self.run_one("/files/x/a.bin")
        self.assertEqual(job.filename, "a (1).bin")
        self.assertEqual((self.dir / "a.bin").read_bytes(), b"mine")

    def _file_appears_after_reserve(self, q, content=b"theirs"):
        """Make a file appear at the reserved name while the download is running."""
        reserve = q._reserve

        def reserve_then_take(folder, name):
            path = reserve(folder, name)
            if not (folder / name).exists():  # first reservation only
                (folder / name).write_bytes(content)
            return path

        q._reserve = reserve_then_take

    def test_file_appearing_during_download_not_overwritten(self):
        q = self.queue()
        self._file_appears_after_reserve(q)
        (job,), _ = q.add([self.server.base + "/files/x/a.bin"], self.dir)
        q.wait_idle()
        self.assertEqual(job.state, DONE, job.message)
        self.assertEqual((self.dir / "a.bin").read_bytes(), b"theirs")
        self.assertEqual(job.filename, "a (1).bin")
        self.assertEqual(job.output, str(self.dir / "a (1).bin"))
        self.assertEqual((self.dir / "a (1).bin").read_bytes(), b"data:a.bin")
        self.assertEqual(self.files(), ["a (1).bin", "a.bin"])

    def test_no_hard_links_still_never_overwrites(self):
        q = self.queue()
        self._file_appears_after_reserve(q)
        with mock.patch("dlqueue.download.os.link", side_effect=OSError(errno.EPERM, "no links")) as link:
            (job,), _ = q.add([self.server.base + "/files/x/a.bin"], self.dir)
            q.wait_idle()
        self.assertTrue(link.called)
        self.assertEqual(job.state, DONE, job.message)
        self.assertEqual((self.dir / "a.bin").read_bytes(), b"theirs")
        self.assertEqual(job.filename, "a (1).bin")
        self.assertEqual((self.dir / "a (1).bin").read_bytes(), b"data:a.bin")
        self.assertEqual(self.files(), ["a (1).bin", "a.bin"])

    def test_no_hard_links_saves_normally(self):
        with mock.patch("dlqueue.download.os.link", side_effect=OSError(errno.EPERM, "no links")):
            job, _ = self.run_one("/files/x/a.bin")
        self.assertEqual(job.state, DONE, job.message)
        self.assertEqual((self.dir / "a.bin").read_bytes(), b"data:a.bin")
        self.assertEqual(self.files(), ["a.bin"])

    def test_concurrent_same_name_get_distinct_files(self):
        q = self.queue(workers=3)
        urls = [f"{self.server.base}/files/{d}/same.bin" for d in "abc"]
        q.add(urls, self.dir)
        q.wait_idle()
        self.assertEqual(self.files(), ["same (1).bin", "same (2).bin", "same.bin"])

    # ---------------------------------------------------------- partial data
    def test_no_content_length(self):
        job, _ = self.run_one("/nolength")
        self.assertEqual(job.state, DONE, job.message)
        self.assertEqual(job.total, 0)
        self.assertEqual((self.dir / "nolength").read_bytes(), b"no length here")

    def test_short_read_fails_and_cleans_up(self):
        job, _ = self.run_one("/short")
        self.assertEqual(job.state, FAILED)
        self.assertEqual(self.files(), [])

    def test_cancel_mid_download_cleans_up(self):
        q = self.queue()
        (job,), _ = q.add([self.server.base + "/slow"], self.dir)
        deadline = time.time() + 10
        while job.done < 256 * 1024 and time.time() < deadline:
            time.sleep(0.05)
        self.assertTrue(q.cancel(job.id))
        q.wait_idle()
        self.assertEqual(job.state, CANCELLED)
        self.assertEqual(self.files(), [])

    def test_retry_after_failure(self):
        job, q = self.run_one("/secure/a.bin", Auth("bearer", "wrong"))
        self.assertTrue(q.retry(job.id))
        q.wait_idle()
        self.assertEqual(q.jobs()[0].state, FAILED)  # same key, same result
        self.assertFalse(q.retry(999))

    # ---------------------------------------------------------- retries and resume
    def test_retries_then_succeeds(self):
        q = self.queue(retries=3)
        (job,), _ = q.add([self.server.base + "/flaky/2/a.bin"], self.dir)
        q.wait_idle()
        self.assertEqual((job.state, job.attempts), (DONE, 3), job.message)
        self.assertEqual((self.dir / "a.bin").read_bytes(), b"data:a.bin")

    def test_gives_up_after_retries(self):
        q = self.queue(retries=2)
        (job,), _ = q.add([self.server.base + "/always500"], self.dir)
        q.wait_idle()
        self.assertEqual((job.state, job.attempts), (FAILED, 3))
        self.assertIn("HTTP 500", job.message)
        self.assertIn("gave up after 3 attempts", job.message)
        self.assertEqual(self.server.counts["/always500"], 3)
        self.assertEqual(self.files(), [])

    def test_client_errors_not_retried(self):
        q = self.queue(retries=3)
        (job,), _ = q.add([self.server.base + "/secure/a.bin"], self.dir, Auth("bearer", "wrong"))
        q.wait_idle()
        self.assertEqual((job.state, job.attempts), (FAILED, 1))
        self.assertEqual(self.server.counts["/secure/a.bin"], 1)

    def test_retry_after_is_honoured(self):
        q = self.queue(retries=1, backoff=0)
        (job,), _ = q.add([self.server.base + "/busy"], self.dir)
        start = time.monotonic()
        q.wait_idle()
        self.assertEqual(job.state, DONE, job.message)
        self.assertGreaterEqual(time.monotonic() - start, 0.9)

    def test_resume_continues_partial_file(self):
        q = self.queue(retries=2)
        (job,), _ = q.add([self.server.base + "/resume/big.bin"], self.dir)
        q.wait_idle()
        self.assertEqual((job.state, job.attempts), (DONE, 2), job.message)
        self.assertEqual((self.dir / "big.bin").read_bytes(), FileServer.RESUME_BODY)
        second = [r for r in self.server.requests if r["path"] == "/resume/big.bin"][1]["headers"]
        half = len(FileServer.RESUME_BODY) // 2
        self.assertEqual((second.get("Range"), second.get("If-Range")), (f"bytes={half}-", '"v1"'))
        self.assertEqual(self.files(), ["big.bin"])

    def test_resume_without_total_size(self):
        # 206 with Content-Range "bytes N-M/*" and no Content-Length: the size comes from M.
        q = self.queue(retries=2)
        (job,), _ = q.add([self.server.base + "/resumestar/big.bin"], self.dir)
        q.wait_idle()
        self.assertEqual((job.state, job.attempts), (DONE, 2), job.message)
        self.assertEqual(job.total, len(FileServer.RESUME_BODY))
        self.assertEqual((self.dir / "big.bin").read_bytes(), FileServer.RESUME_BODY)
        self.assertEqual(self.files(), ["big.bin"])

    def test_server_ignoring_range_restarts_cleanly(self):
        q = self.queue(retries=2)
        (job,), _ = q.add([self.server.base + "/noresume/big.bin"], self.dir)
        q.wait_idle()
        self.assertEqual(job.state, DONE, job.message)
        self.assertEqual((self.dir / "big.bin").read_bytes(), FileServer.RESUME_BODY)  # not doubled

    def test_cancel_during_backoff_is_quick_and_cleans_up(self):
        q = self.queue(retries=5, backoff=30)
        (job,), _ = q.add([self.server.base + "/resume/big.bin"], self.dir)
        deadline = time.time() + 10
        while not job.message.startswith("retry") and time.time() < deadline:
            time.sleep(0.05)
        self.assertTrue(job.message.startswith("retry 1/5 in 30s"), job.message)
        self.assertTrue(list(self.dir.glob("*.part")))  # kept for the next attempt
        start = time.monotonic()
        q.cancel(job.id)
        q.wait_idle()
        self.assertLess(time.monotonic() - start, 2)
        self.assertEqual(job.state, CANCELLED)
        self.assertEqual(self.files(), [])

    def test_negative_settings_rejected(self):
        with self.assertRaises(ValueError):
            DownloadQueue(retries=-1)

    # ---------------------------------------------------------- after-download hook
    def test_on_saved_hook_gets_job_and_path(self):
        seen = []

        def hook(job, path):
            seen.append((job.after, path.name, path.read_bytes()))
            job.linked_id = 42
            job.message = "saved; handed on"

        q = self.queue(on_saved=hook)
        (job,), _ = q.add([self.server.base + "/files/x/a.zip"], self.dir, after={"convert": True})
        q.wait_idle()
        self.assertEqual(seen, [({"convert": True}, "a.zip", b"data:a.zip")])
        self.assertEqual((job.state, job.linked_id, job.message), (DONE, 42, "saved; handed on"))
        self.assertEqual(q.snapshot()[0]["after"], {"convert": True})

    def test_hook_not_called_on_failure(self):
        seen = []
        q = self.queue(on_saved=lambda job, path: seen.append(path))
        q.add([self.server.base + "/missing"], self.dir)
        q.wait_idle()
        self.assertEqual(seen, [])

    def test_hook_error_keeps_file(self):
        def hook(job, path):
            raise RuntimeError("converter is down")

        q = self.queue(on_saved=hook)
        (job,), _ = q.add([self.server.base + "/files/x/a.bin"], self.dir)
        q.wait_idle()
        self.assertEqual(job.state, DONE)
        self.assertIn("after-download step failed: converter is down", job.message)
        self.assertEqual(self.files(), ["a.bin"])

    def test_check_after_validates_on_add(self):
        def check(after):
            if after.get("quality", 80) > 100:
                raise ValueError("quality must be 1-100")
            return {"quality": 80, **after}

        q = self.queue(check_after=check)
        with self.assertRaisesRegex(ValueError, "quality"):
            q.add([self.server.base + "/files/x/a.bin"], self.dir, after={"quality": 101})
        q.set_paused(True)
        (job,), _ = q.add([self.server.base + "/files/x/a.bin"], self.dir)
        self.assertEqual(job.after, {"quality": 80})

    def test_retry_keeps_after(self):
        q = self.queue()
        (job,), _ = q.add([self.server.base + "/missing"], self.dir, after={"x": 1})
        q.wait_idle()
        self.assertTrue(q.retry(job.id))
        self.assertEqual(q.jobs()[0].after, {"x": 1})

    # ---------------------------------------------------------- name helpers
    def test_safe_name(self):
        self.assertEqual(safe_name("../../evil name.zip"), "evil name.zip")
        self.assertEqual(safe_name("..\\x\\..hidden"), "hidden")
        self.assertEqual(safe_name("a%2Fb.zip"), "b.zip")
        self.assertEqual(safe_name('a<b>:c"d|e?f*.zip'), "a_b__c_d_e_f_.zip")
        self.assertEqual(safe_name("..."), "")

    def test_disposition_name(self):
        self.assertEqual(disposition_name('attachment; filename="a b.zip"'), "a b.zip")
        self.assertEqual(
            disposition_name("attachment; filename=\"x.zip\"; filename*=UTF-8''Vol%C3%A9%2001.zip"),
            "Volé 01.zip",
        )
        self.assertEqual(disposition_name(None), "")
        self.assertEqual(disposition_name("inline"), "")

    # ---------------------------------------------------------- validation
    def test_validation(self):
        q = self.queue()
        bad = [
            (["ftp://x/y.zip"], self.dir, None),
            (["file:///etc/passwd"], self.dir, None),
            (["not a url"], self.dir, None),
            ([], self.dir, None),
            (["http://x/y"], self.dir / "missing", None),
            (["http://x/y"], "", None),
            (["http://x/y"], "  ", None),
            (["http://x/y"], self.dir, Auth("bearer", "")),
            (["http://x/y"], self.dir, Auth("bearer", "a\r\nX-Evil: 1")),
            (["http://x/y"], self.dir, Auth("header", KEY, "Bad:Name")),
            (["http://x/y"], self.dir, Auth("header", KEY, "")),
            (["http://x/y"], self.dir, Auth("query", KEY, "a b")),
            (["http://x/y"], self.dir, Auth("basic", KEY)),
        ]
        for urls, dest, auth in bad:
            with self.subTest(urls=urls, dest=dest, auth=auth), self.assertRaises(ValueError):
                q.add(urls, dest, auth)
        self.assertEqual(q.jobs(), [])

    def test_dedup_same_url_same_folder(self):
        q = self.queue()
        q.set_paused(True)
        url = self.server.base + "/files/x/a.bin"
        self.assertEqual(len(q.add([url, url], self.dir)[0]), 1)
        self.assertEqual(q.add([url], self.dir)[1], 1)
        other = self.dir / "o"
        other.mkdir()
        self.assertEqual(len(q.add([url], other)[0]), 1)

    def test_pause_holds_work(self):
        q = self.queue()
        q.set_paused(True)
        (job,), _ = q.add([self.server.base + "/files/x/a.bin"], self.dir)
        time.sleep(0.3)
        self.assertEqual(job.state, "queued")
        q.set_paused(False)
        q.wait_idle()
        self.assertEqual(job.state, DONE)

    def test_shutdown_cancels_running(self):
        q = DownloadQueue(workers=1, timeout=10).start()
        (job,), _ = q.add([self.server.base + "/slow"], self.dir)
        while job.done == 0:
            time.sleep(0.05)
        t = threading.Thread(target=q.shutdown)
        t.start()
        t.join(10)
        self.assertFalse(t.is_alive())
        self.assertEqual(job.state, CANCELLED)
        self.assertEqual(self.files(), [])


class ResumeTests(unittest.TestCase):
    """``keep_parts`` and ``add(resume=)``: carrying on in a new queue, as a host does after a restart."""

    HALF = len(FileServer.RESUME_BODY) // 2  # where /resume cuts the first request off

    setUp, tearDown, queue, files = (
        DownloadTests.setUp,
        DownloadTests.tearDown,
        DownloadTests.queue,
        DownloadTests.files,
    )

    def stopped(self, path="/resume/big.bin", **kw):
        """A download stopped by a shutdown half way: what the host saved, and the job."""
        kw.setdefault("keep_parts", True)
        q = self.queue(retries=5, backoff=30, **kw)
        with mock.patch.object(download, "SAFE_BYTES", 1024):
            (job,), _ = q.add([self.server.base + path], self.dir)
            deadline = time.time() + 10
            while not job.message.startswith("retry") and time.time() < deadline:
                time.sleep(0.02)
        saved = job.resume
        q.shutdown()
        return saved, job

    def carry_on(self, resume, path="/resume/big.bin", **kw):
        q = self.queue(keep_parts=True, **kw)
        (job,), _ = q.add([self.server.base + path], self.dir, resume=resume)
        q.wait_idle()
        return job

    def part(self):
        return self.dir / "big.bin.part"

    def test_carries_on_after_a_shutdown(self):
        saved, job = self.stopped()
        self.assertEqual(saved, {"filename": "big.bin", "size": self.HALF, "validator": '"v1"'})
        self.assertEqual((job.state, job.message), (CANCELLED, "stopped; partial file kept"))
        self.assertEqual(self.files(), ["big.bin.part"])
        self.assertNotIn("resume", job.to_dict())
        messages = []
        with mock.patch.object(
            DownloadQueue, "_place", autospec=True, side_effect=DownloadQueue._place
        ) as place:
            place.side_effect = lambda part, path: (messages.append(new.message), part.rename(path))
            q = self.queue(keep_parts=True)
            q.set_paused(True)
            (new,), _ = q.add([self.server.base + "/resume/big.bin"], self.dir, resume=saved)
            q.set_paused(False)
            q.wait_idle()
        self.assertEqual((new.state, new.resume, messages), (DONE, None, ["carrying on from 50%"]))
        self.assertEqual((self.dir / "big.bin").read_bytes(), FileServer.RESUME_BODY)
        self.assertEqual(self.server.requests[-1]["headers"]["Range"], f"bytes={self.HALF}-")
        self.assertEqual(len(self.server.requests), 2)
        self.assertEqual(self.files(), ["big.bin"])

    def test_what_follows_the_safe_point_is_never_used(self):
        # A kill or a power cut: the file is longer than the safe size, and its end is damaged.
        saved, _ = self.stopped()
        with open(self.part(), "ab") as f:
            f.write(b"\0" * 5000)
        job = self.carry_on(saved)
        self.assertEqual(job.state, DONE, job.message)
        self.assertEqual((self.dir / "big.bin").read_bytes(), FileServer.RESUME_BODY)
        self.assertEqual(self.server.requests[-1]["headers"]["Range"], f"bytes={self.HALF}-")

    def test_starts_over_when_the_part_is_short_or_gone(self):
        for size in (self.HALF - 1, None):
            with self.subTest(size=size):
                saved, _ = self.stopped()
                if size is None:
                    self.part().unlink()
                else:
                    with open(self.part(), "r+b") as f:
                        f.truncate(size)
                job = self.carry_on(saved)
                self.assertEqual(job.state, DONE, job.message)
                self.assertNotIn("Range", self.server.requests[-1]["headers"])
                self.assertEqual((self.dir / "big.bin").read_bytes(), FileServer.RESUME_BODY)
                self.assertEqual(self.files(), ["big.bin"])
                (self.dir / "big.bin").unlink()
                self.server.counts.clear()

    def test_a_changed_file_starts_over_and_says_so(self):
        saved, _ = self.stopped()
        self.server.etag, self.server.body = '"v2"', b"new" * 90000
        states = []  # (resume, size of the .part) at each change: what the host would save
        q = self.queue(keep_parts=True)
        q.on_change = lambda j: states.append(
            (j.resume, self.part().stat().st_size if self.part().exists() else None)
        )
        with mock.patch.object(DownloadQueue, "_move_into_place", autospec=True) as move:
            said = []
            move.side_effect = lambda _q, j, state: said.append(j.message)
            q.add([self.server.base + "/resume/big.bin"], self.dir, resume=saved)
            q.wait_idle()
        self.assertEqual(said, ["starting over: the file changed on the server"])
        self.assertEqual(self.part().read_bytes(), self.server.body)
        # Told before the first byte was overwritten.
        self.assertIn((None, self.HALF), states)
        self.assertLess(states.index((saved, self.HALF)), states.index((None, self.HALF)))

    def test_a_server_without_ranges_starts_over(self):
        saved, _ = self.stopped("/noresume/big.bin")
        with mock.patch.object(DownloadQueue, "_move_into_place", autospec=True) as move:
            said = []
            move.side_effect = lambda _q, j, state: said.append(j.message)
            self.carry_on(saved, "/noresume/big.bin")
        self.assertEqual(said, ["starting over: the server can't continue it"])
        self.assertEqual(self.part().read_bytes(), FileServer.RESUME_BODY)

    def test_a_finished_file_with_the_name_is_left_alone(self):
        saved, _ = self.stopped()
        (self.dir / "big.bin").write_bytes(b"mine")
        job = self.carry_on(saved)
        self.assertEqual((job.state, job.filename), (DONE, "big (1).bin"))
        self.assertEqual((self.dir / "big.bin").read_bytes(), b"mine")
        self.assertEqual((self.dir / "big (1).bin").read_bytes(), FileServer.RESUME_BODY)
        self.assertEqual(self.files(), ["big (1).bin", "big.bin"])

    def test_a_waiting_download_holds_its_name_and_keeps_its_place(self):
        saved, _ = self.stopped()
        q = self.queue(keep_parts=True)
        q.set_paused(True)
        (job,), _ = q.add([self.server.base + "/resume/big.bin"], self.dir, resume=saved)
        self.assertEqual((job.resume, job.to_dict()["name"]), (saved, "big.bin"))
        self.assertEqual(q._reserve(self.dir, "big.bin").name, "big (1).bin")
        q.shutdown()  # a second restart, before its turn came
        self.assertEqual((job.resume, self.files()), (saved, ["big.bin.part"]))
        again = self.carry_on(saved)
        self.assertEqual(again.state, DONE, again.message)
        self.assertEqual((self.dir / "big.bin").read_bytes(), FileServer.RESUME_BODY)

    def test_cancelling_a_waiting_download_removes_its_part(self):
        for how in ("cancel", "cancel_all"):
            with self.subTest(how=how):
                saved, _ = self.stopped()
                q = self.queue(keep_parts=True)
                q.set_paused(True)
                (job,), _ = q.add([self.server.base + "/resume/big.bin"], self.dir, resume=saved)
                q.cancel(job.id) if how == "cancel" else q.cancel_all()
                self.assertEqual((job.state, job.resume, self.files()), (CANCELLED, None, []))
                self.assertEqual(q._reserve(self.dir, "big.bin").name, "big.bin")  # released
                self.server.counts.clear()

    def test_cancelling_a_running_download_removes_its_part(self):
        q = self.queue(retries=5, backoff=30, keep_parts=True)
        with mock.patch.object(download, "SAFE_BYTES", 1024):
            (job,), _ = q.add([self.server.base + "/resume/big.bin"], self.dir)
            while not job.message.startswith("retry"):
                time.sleep(0.02)
        self.assertIsNotNone(job.resume)
        q.cancel(job.id)
        q.wait_idle()
        self.assertEqual((job.state, job.resume, self.files()), (CANCELLED, None, []))

    def test_a_failure_before_the_first_request_removes_its_part(self):
        saved, _ = self.stopped()

        def refuse(job):
            raise ValueError("no key for this site")

        q = self.queue(keep_parts=True, auth_for=refuse)
        (job,), _ = q.add([self.server.base + "/resume/big.bin"], self.dir, auth_ref="auto", resume=saved)
        q.wait_idle()
        self.assertEqual((job.state, job.message, job.resume), (FAILED, "no key for this site", None))
        self.assertEqual(self.files(), [])

    def test_without_keep_parts_nothing_is_kept_or_flushed(self):
        with mock.patch("dlqueue.download.os.fsync") as fsync:
            saved, _ = self.stopped(keep_parts=False)
        self.assertEqual((saved, self.files(), fsync.call_count), (None, [], 0))

    def test_no_safe_point_without_proof_or_when_the_disk_cant_flush(self):
        with mock.patch.object(download, "SAFE_BYTES", 1):
            q = self.queue(keep_parts=True)
            seen = []
            q.on_change = lambda j: seen.append(j.resume)
            q.add([self.server.base + "/files/a.bin"], self.dir)  # no ETag, no Last-Modified
            q.wait_idle()
            self.assertEqual(set(map(str, seen)), {"None"})
        with mock.patch("dlqueue.download.os.fsync", side_effect=OSError(errno.EINVAL, "no")):
            saved, _ = self.stopped()
        self.assertIsNone(saved)
        self.assertEqual(self.files(), ["a.bin"])  # nothing to continue, so the .part is removed

    def test_a_server_that_ignores_if_range_never_mixes_two_versions(self):
        saved, _ = self.stopped()
        self.server.etag, self.server.if_range = '"v2"', False
        self.server.body = b"\7" * len(FileServer.RESUME_BODY)  # the same size
        job = self.carry_on(saved)
        self.assertEqual(job.state, DONE, job.message)
        self.assertTrue((self.dir / "big.bin").read_bytes() == self.server.body)

    def test_how_a_206_shows_another_version(self):
        date, later = "Thu, 31 Dec 2026 10:00:00 GMT", "Fri, 01 Jan 2027 10:00:00 GMT"
        for validator, headers, same in (
            ('"v1"', {"ETag": '"v1"', "Last-Modified": later}, True),
            ('"v1"', {"ETag": '"v2"'}, False),
            ('"v1"', {"ETag": 'W/"v1"'}, True),  # a proxy made it weak
            ('"v1"', {"Last-Modified": date}, True),  # says nothing about the ETag
            ("abc123", {"ETag": "abc123", "Last-Modified": date}, True),  # some servers leave out the quotes
            ("abc123", {"ETag": "zzz"}, False),
            (date, {"Last-Modified": date, "ETag": '"v1"'}, True),
            (date, {"Last-Modified": later}, False),
            (date, {}, True),
        ):
            with self.subTest(validator=validator, headers=headers):
                self.assertEqual(download._same_file(validator, headers), same)

    def test_cancel_all_goes_on_past_a_file_it_cant_remove(self):
        saved, _ = self.stopped()
        other = self.dir / "other"
        other.mkdir()
        (other / "big.bin.part").write_bytes(self.part().read_bytes())
        q = self.queue(keep_parts=True)
        q.set_paused(True)
        url = self.server.base + "/resume/big.bin"
        (stuck,), _ = q.add([url], self.dir, resume=saved)
        q.add([url], other, resume=saved)
        real = Path.unlink

        def unlink(path, **kw):
            if path == self.part():
                raise PermissionError(errno.EACCES, "Permission denied")
            return real(path, **kw)

        with mock.patch.object(Path, "unlink", unlink):
            self.assertEqual(q.cancel_all(), 2)
        self.assertEqual((list(other.iterdir()), q._reserved), ([], set()))
        self.assertEqual(stuck.message, "cancelled; its partial file couldn't be removed: Permission denied")

    def test_clearing_during_cancel_all_leaves_no_part(self):
        saved, _ = self.stopped()
        q = self.queue(keep_parts=True)
        q.set_paused(True)
        q.add([self.server.base + "/resume/big.bin"], self.dir, resume=saved)
        q.on_change = lambda j: q.clear_finished()
        q.cancel_all()
        self.assertEqual((q.jobs(), self.files(), q._reserved), ([], [], set()))

    def test_a_refused_range_starts_over_without_retries(self):
        saved, _ = self.stopped()
        self.server.refuse_ranges = True
        job = self.carry_on(saved)  # retries=0
        self.assertEqual((job.state, job.attempts), (DONE, 1), job.message)
        self.assertEqual((self.dir / "big.bin").read_bytes(), FileServer.RESUME_BODY)

    def test_no_safe_point_after_a_failed_flush(self):
        # The system reports a lost write once: the flush after it succeeds and proves nothing.
        self.server.body = b"x" * (4 * download.CHUNK)
        self.server.counts["/resume/big.bin"] = 1
        sizes = []
        q = self.queue(keep_parts=True)
        q.on_change = lambda j: sizes.append(j.resume and j.resume["size"])
        flushes = [None, OSError(errno.EIO, "lost"), None, None]
        with (
            mock.patch.object(download, "SAFE_BYTES", 1),
            mock.patch("dlqueue.download.os.fsync", side_effect=flushes),
        ):
            q.add([self.server.base + "/resume/big.bin"], self.dir)
            q.wait_idle()
        self.assertEqual({x for x in sizes if x}, {download.CHUNK})

    def test_a_download_that_fails_during_the_shutdown_keeps_its_part(self):
        saved, _ = self.stopped()
        reading, stopping = threading.Event(), threading.Event()

        def take(q, job, n):  # the last attempt's read fails while harbor is stopping
            reading.set()
            stopping.wait(10)
            job.cancel.wait(10)
            raise TimeoutError("timed out")

        q = self.queue(keep_parts=True)
        with mock.patch.object(DownloadQueue, "_take", take):
            (job,), _ = q.add([self.server.base + "/resume/big.bin"], self.dir, resume=saved)
            self.assertTrue(reading.wait(10))
            stopping.set()
            q.shutdown()
        self.assertEqual((job.resume, self.files()), (saved, ["big.bin.part"]))

    def test_two_cancels_remove_the_part_once(self):
        saved, _ = self.stopped()
        q = self.queue(keep_parts=True)
        q.set_paused(True)
        (job,), _ = q.add([self.server.base + "/resume/big.bin"], self.dir, resume=saved)
        released = []
        with mock.patch.object(q, "_release", side_effect=released.append):
            # The second cancel arrives while the first is removing the file.
            real = Path.unlink

            def unlink(path, **kw):
                if not released and not nested:
                    nested.append(1)
                    q.cancel_all()
                return real(path, **kw)

            nested = []
            with mock.patch.object(Path, "unlink", unlink):
                q.cancel(job.id)
        self.assertEqual((released, self.files()), ([self.dir / "big.bin"], []))

    def test_cancel_all_covers_a_download_added_meanwhile(self):
        saved, _ = self.stopped()
        q = self.queue(keep_parts=True)
        q.set_paused(True)
        real = BaseQueue.cancel_all

        def late(queue):
            q.add([self.server.base + "/resume/big.bin"], self.dir, resume=saved)
            return real(queue)

        with mock.patch.object(BaseQueue, "cancel_all", late):
            self.assertEqual(q.cancel_all(), 1)
        self.assertEqual((self.files(), q._reserved), ([], set()))

    def test_a_safe_point_by_time_on_a_slow_download(self):
        q = self.queue(keep_parts=True)
        with mock.patch.object(download, "SAFE_SECONDS", 0.0):
            self.server.body = b"x" * (3 * download.CHUNK)
            self.server.counts["/resume/big.bin"] = 1  # send it all at once
            sizes = []
            q.on_change = lambda j: sizes.append(j.resume and j.resume["size"])
            q.add([self.server.base + "/resume/big.bin"], self.dir)
            q.wait_idle()
        self.assertEqual([x for x in sizes if x], [download.CHUNK, 2 * download.CHUNK])  # not at the end

    def test_a_bad_resume_is_refused(self):
        q = self.queue(keep_parts=True)
        good = {"filename": "a.bin", "size": 5, "validator": '"v1"'}
        for bad in (
            {},
            good | {"filename": "../a.bin"},
            good | {"filename": "/etc/x"},
            good | {"filename": "a\\b"},
            good | {"filename": ".."},
            good | {"filename": None},
            good | {"size": 0},
            good | {"size": "5"},
            good | {"validator": ""},
            good | {"validator": "a\r\nX: y"},
        ):
            with self.subTest(bad=bad), self.assertRaises(ValueError):
                q.add([self.server.base + "/files/a.bin"], self.dir, resume=bad)
        with self.assertRaises(ValueError):
            q.add([self.server.base + "/files/a", self.server.base + "/files/b"], self.dir, resume=good)
        self.assertEqual(q.jobs(), [])


class MinFreeTests(unittest.TestCase):
    """``min_free``: downloads wait while a drive is short. The drives are made up: ``self.free`` is what
    each folder's drive answers, as (drive number, free bytes), an exception, or an Event to hang on."""

    SIZE = len(FileServer.RESUME_BODY)
    HALF = SIZE // 2

    queue, files, part = DownloadTests.queue, DownloadTests.files, ResumeTests.part
    stopped = ResumeTests.stopped

    def setUp(self):
        DownloadTests.setUp(self)
        self.free = {str(self.dir): (1, 10**9)}
        self.asked = []
        self.server.files |= dict.fromkeys(("big.bin", "one.bin", "two.bin"), FileServer.RESUME_BODY)
        for name, value in (
            ("look", self.look),
            ("CHECK_EVERY", 0.1),
            ("ANSWER_WAIT", 0.5),
            ("EXPIRES", 0.6),
        ):
            patch = mock.patch.object(space, name, value)
            patch.start()
            self.addCleanup(patch.stop)

    tearDown = DownloadTests.tearDown

    def look(self, folder):
        self.asked.append(folder)
        answer = self.free[folder]
        if isinstance(answer, threading.Event):
            answer.wait(30)
            raise OSError("gone")
        if isinstance(answer, Exception):
            raise answer
        return space.Drive(answer[0], f"/drive{answer[0]}", answer[1])

    def set_free(self, free, folder=None):
        self.free[str(folder or self.dir)] = (self.free[str(folder or self.dir)][0], free)

    def add(self, q, *paths, dest=None, **kw):
        return q.add([self.server.base + p for p in paths], dest or self.dir, **kw)[0]

    def until(self, check, what="it"):
        deadline = time.time() + 10
        while not check():
            self.assertLess(time.time(), deadline, f"{what} never happened")
            time.sleep(0.01)

    def waits(self, q, job):
        self.until(lambda: job.state == QUEUED and job.id in q.low_space(), "waiting for space")

    def test_waits_for_room_then_starts_by_itself(self):
        self.set_free(500)
        q = self.queue(min_free=1000)
        jobs = self.add(q, *(f"/files/{n}.bin" for n in range(6)))
        self.until(lambda: len(q.low_space()) == 6)
        time.sleep(0.3)
        self.assertLessEqual(len(self.server.requests), 2 * q.workers)  # not one for each in the queue
        self.assertEqual({d["waiting"] for d in q.snapshot()}, {"space"})
        self.assertEqual({j.message for j in jobs}, {""})
        self.assertEqual(self.files(), [])
        self.set_free(10**9)
        q.wait_idle()
        self.assertEqual({(j.state, j.attempts) for j in jobs}, {(DONE, 1)})
        self.assertEqual({d["waiting"] for d in q.snapshot()}, {""})

    def test_off_by_default_and_never_asks(self):
        self.set_free(0)
        q = self.queue()
        (job,) = self.add(q, "/files/a.bin")
        q.wait_idle()
        self.assertEqual((job.state, self.asked), (DONE, []))

    def test_one_that_does_not_fit_waits_and_a_smaller_one_passes(self):
        self.set_free(1000 + self.SIZE - 1)
        q = self.queue(workers=1, min_free=1000)
        big, small = self.add(q, "/files/big.bin", "/files/small.bin")
        self.until(lambda: small.state == DONE)
        self.waits(q, big)
        self.assertEqual(
            (big.filename, big.total, big.done, big.attempts, big.started_at), (None, self.SIZE, 0, 0, None)
        )
        self.assertEqual(self.files(), ["small.bin"])
        self.set_free(1000 + self.SIZE)
        q.wait_idle()
        self.assertEqual((big.state, self.files()), (DONE, ["big.bin", "small.bin"]))

    def test_the_server_is_not_asked_again_and_again(self):
        self.set_free(1000 + self.SIZE - 1)
        q = self.queue(min_free=1000)
        (big,) = self.add(q, "/files/big.bin")
        self.waits(q, big)
        time.sleep(0.5)
        self.assertEqual(len(self.server.requests), 1)

    def test_keeps_its_place_in_the_queue(self):
        self.set_free(10)
        q = self.queue(workers=1, min_free=1000)
        jobs = self.add(q, *(f"/files/{n}.bin" for n in range(4)))
        self.until(lambda: len(q.low_space()) == 4)
        self.assertEqual(list(q._pending), [j.id for j in jobs])

    def held(self, **kw):
        """A download carried on from half way that has to wait."""
        saved, _ = self.stopped()
        self.server.requests.clear()
        self.set_free(1000 + self.HALF - 1)
        q = self.queue(keep_parts=True, min_free=1000, **kw)
        (job,) = self.add(q, "/resume/big.bin", resume=saved)
        self.waits(q, job)
        return q, job, saved

    def test_a_carried_on_download_keeps_its_part_while_it_waits(self):
        q, job, saved = self.held()
        self.assertEqual((job.resume, job.done, job.total), (saved, self.HALF, self.SIZE))
        self.assertEqual((self.part().stat().st_size, job.filename), (self.HALF, "big.bin"))
        self.server.files["big.bin"] = b"small"
        (other,) = self.add(q, "/files/big.bin")  # its name stays taken
        self.until(lambda: other.state == DONE)
        self.assertEqual(other.filename, "big (1).bin")
        self.set_free(1000 + self.HALF)  # only what is left has to fit
        q.wait_idle()
        self.assertEqual((job.state, (self.dir / "big.bin").read_bytes()), (DONE, FileServer.RESUME_BODY))
        self.assertEqual(
            {r["headers"].get("Range") for r in self.server.requests if "resume" in r["path"]},
            {f"bytes={self.HALF}-"},
        )

    def test_cancelled_while_it_waits(self):
        for cancel in (lambda q, j: q.cancel(j.id), lambda q, j: q.cancel_all()):
            q, job, _ = self.held()
            cancel(q, job)
            self.assertEqual((job.state, self.files(), q._reserved), (CANCELLED, [], set()))
            q.shutdown()
            self.server.counts.clear()

    def test_a_shutdown_while_it_waits_keeps_the_part(self):
        q, job, saved = self.held()
        q.shutdown()
        self.assertEqual((job.resume, self.files()), (saved, ["big.bin.part"]))

    def changed_file(self, etag, **server):
        saved, _ = self.stopped()
        self.server.etag = etag
        for k, v in server.items():
            setattr(self.server, k, v)
        self.set_free(1000 + self.SIZE - 1)
        q = self.queue(keep_parts=True, min_free=1000)
        (job,) = self.add(q, "/resume/big.bin", resume=saved)
        self.waits(q, job)
        self.assertEqual((job.done, job.message, self.files()), (0, "", []))
        self.set_free(1000 + 100)
        self.server.files["big.bin"] = b"small"
        (other,) = self.add(q, "/files/big.bin")
        self.until(lambda: other.state == DONE)
        self.assertEqual(other.filename, "big (1).bin")
        self.set_free(10**9)
        q.wait_idle()
        self.assertEqual((job.state, (self.dir / "big.bin").read_bytes()), (DONE, FileServer.RESUME_BODY))

    def test_a_part_the_server_refuses_to_continue_keeps_its_name(self):
        self.changed_file('"v1"', refuse_ranges=True)

    def test_a_changed_file_that_has_to_wait_keeps_its_name(self):
        self.changed_file('"v2"', if_range=False)

    def while_asked(self, act):
        """A carried-on download that doesn't fit, with ``act(q, job)`` done while its drive is asked."""
        saved, _ = self.stopped()
        self.set_free(10**9)
        q = self.queue(keep_parts=True, min_free=1000)
        q.set_paused(True)
        ask = q._space.ask

        def asked(folders, wait=0, stop=None):
            ask(folders, wait)
            if wait:
                self.set_free(10)
                ask(folders, wait)
                act(q, job)

        with mock.patch.object(q._space, "ask", asked):
            (job,) = self.add(q, "/resume/big.bin", resume=saved)
            q.set_paused(False)
            q.wait_idle()
        self.assertEqual(job.state, CANCELLED)
        return saved, job

    def test_cancelled_while_the_drive_is_asked(self):
        _, job = self.while_asked(lambda q, job: q.cancel(job.id))
        self.assertEqual((job.resume, self.files()), (None, []))

    def test_stopped_while_the_drive_is_asked(self):
        def stop(q, job):
            threading.Thread(target=q.shutdown).start()
            self.until(job.cancel.is_set)

        saved, job = self.while_asked(stop)
        self.assertEqual((job.resume, job.message), (saved, "stopped; partial file kept"))
        self.assertEqual(self.files(), ["big.bin.part"])

    def test_two_answers_at_once_share_the_room(self):
        self.set_free(1000 + 2 * self.SIZE - 1)
        both, claim = threading.Barrier(2), DownloadQueue._claim_space

        def together(q, job, *a):
            if job.attempts == 1 and not both.broken:
                try:
                    both.wait(3)
                except threading.BrokenBarrierError:
                    pass
            claim(q, job, *a)

        gate = threading.Event()
        with (
            mock.patch.object(DownloadQueue, "_claim_space", together),
            mock.patch.object(DownloadQueue, "_take", lambda *a: gate.wait(10)),
        ):
            q = self.queue(workers=2, min_free=1000)
            jobs = self.add(q, "/files/one.bin", "/files/two.bin")
            self.until(
                lambda: len(q.low_space()) == 1 and sorted(j.state for j in jobs) == ["queued", "running"]
            )
            both.abort()
            gate.set()
            self.set_free(10**9)
            q.wait_idle()
        self.assertEqual({j.state for j in jobs}, {DONE})

    def test_another_drive_that_is_short(self):
        also = self.dir / "also"
        also.mkdir()
        self.free[str(also)] = (2, 500)
        q = self.queue(min_free=1000, space_also=[also])
        (job,) = self.add(q, "/files/a.bin")
        self.waits(q, job)
        self.assertEqual(q.snapshot()[0]["waiting"], "space-also")
        self.assertEqual(q.low_space()[job.id][0].mount, "/drive2")
        self.set_free(5000, also)
        q.wait_idle()
        self.assertEqual(job.state, DONE)

    def beside_a_running_one(self, *space_also, min_free=1000, drive=3):
        """A second download while one of the same size runs into a folder on another drive."""
        other = self.dir / "other"
        other.mkdir()
        self.free[str(other)] = (drive, 10**9 if drive == 3 else 1000 + self.SIZE)
        self.set_free(1000 + self.SIZE)
        gate = threading.Event()
        self.addCleanup(gate.set)
        with mock.patch.object(DownloadQueue, "_take", lambda *a: gate.wait(10)):
            q = self.queue(workers=3, min_free=min_free, space_also=space_also)
            (first,) = self.add(q, "/files/one.bin", dest=other)
            self.until(lambda: first.filename)
            (second,) = self.add(q, "/files/two.bin")
            yield q, second
            gate.set()
            q.wait_idle()
        self.assertEqual((first.state, second.state), (DONE, DONE))

    def test_a_running_download_on_another_drive_takes_no_room(self):
        for _, second in self.beside_a_running_one():
            self.until(lambda: second.filename)  # noqa: B023 - run once

    def test_a_limit_set_while_two_run_counts_both(self):
        for q, _ in self.beside_a_running_one(min_free=0, drive=1):
            room = (1, 1000 + 3 * self.SIZE - 1)  # one byte short, and only if both are counted
            self.free[str(self.dir / "other")] = self.free[str(self.dir)] = room
            self.until(lambda: sum(j.total for j in q.jobs()) == 2 * self.SIZE)  # noqa: B023 - run once
            q.set_min_free(1000)
            (third,) = self.add(q, "/files/big.bin")
            self.waits(q, third)
            self.free[str(self.dir / "other")] = self.free[str(self.dir)] = (1, 10**9)

    def test_every_running_download_counts_for_the_extra_drive(self):
        also = self.dir / "also"
        also.mkdir()
        self.free[str(also)] = (2, 1000 + self.SIZE)
        for q, second in self.beside_a_running_one(also):
            self.waits(q, second)
            self.set_free(10**9, also)

    def test_a_drive_that_never_answers_holds_nothing_up(self):
        dead, also = threading.Event(), self.dir / "also"
        also.mkdir()
        self.addCleanup(dead.set)
        self.free[str(also)] = dead
        q = self.queue(min_free=1000, space_also=[also])
        began = time.time()
        jobs = self.add(q, *(f"/files/{n}.bin" for n in range(6)))
        q.wait_idle()
        self.assertEqual({j.state for j in jobs}, {DONE})
        self.assertLess(time.time() - began, 3)  # waited for once, not once for each download
        self.assertEqual(self.asked.count(str(also)), 1)
        began = time.time()
        q.shutdown()
        self.assertLess(time.time() - began, 1)

    def test_cancel_and_shutdown_do_not_wait_for_a_silent_drive(self):
        also = self.dir / "also"
        also.mkdir()
        for end in (lambda q, job: q.cancel(job.id), lambda q, job: q.shutdown()):
            dead = self.free[str(also)] = threading.Event()
            self.addCleanup(dead.set)
            with mock.patch.object(space, "ANSWER_WAIT", 5):
                q = self.queue(min_free=1000, space_also=[also])
                (job,) = self.add(q, "/files/a.bin")
                self.until(lambda: job.state == "running" and self.server.requests)  # noqa: B023
                time.sleep(0.2)
                began = time.time()
                end(q, job)
                self.until(lambda: job.state == CANCELLED)  # noqa: B023
            self.assertLess(time.time() - began, 1)
            self.assertEqual((self.files(), q._reserved), (["also"], set()))
            q.shutdown()
            self.server.requests.clear()

    def test_what_is_written_after_an_answer_is_not_room(self):
        # One download writes while another is a little short, on its own drive or on the extra one.
        also = self.dir / "also"
        also.mkdir()
        self.server.files["long.bin"] = b"x" * (download.CHUNK * 40)
        for extra in ((), (also,)):
            with self.subTest(extra=extra):
                room = 1000 + download.CHUNK * 40 + self.SIZE - 1  # both, less one byte

                def look(folder, room=room, extra=extra):
                    if extra and folder == str(self.dir):
                        return space.Drive(1, "/drive1", 10**9)
                    written = sum(f.stat().st_size for f in self.dir.iterdir() if f.is_file())
                    return space.Drive(2, "/drive2", room - written)

                def slow(q, job, n):
                    time.sleep(0.03)
                    return not job.cancel.is_set()

                with (
                    mock.patch.object(space, "look", look),
                    mock.patch.object(space, "CHECK_EVERY", 0.3),
                    mock.patch.object(DownloadQueue, "_take", slow),
                ):
                    q = self.queue(workers=2, min_free=1000, space_also=extra)
                    (long,) = self.add(q, "/files/long.bin")
                    self.until(lambda: long.done)  # noqa: B023
                    (short,) = self.add(q, "/files/big.bin")
                    self.waits(q, short)
                    seen = set()
                    while long.state == "running":
                        seen.add(q.snapshot()[1]["waiting"])
                        time.sleep(0.01)
                    asked = [r for r in self.server.requests if "big.bin" in r["path"]]
                    self.assertEqual((seen, len(asked)), ({"space-also" if extra else "space"}, 1))
                    self.assertEqual((long.state, short.state), (DONE, QUEUED))
                    q.shutdown()
                (self.dir / "long.bin").unlink()
                self.server.requests.clear()

    def test_a_low_answer_does_not_outlive_its_drive(self):
        self.set_free(10)
        q = self.queue(min_free=1000)
        (job,) = self.add(q, "/files/a.bin")
        self.waits(q, job)
        dead = self.free[str(self.dir)] = threading.Event()
        self.addCleanup(dead.set)
        q.wait_idle()
        self.assertEqual(job.state, DONE)

    def test_a_drive_that_cannot_be_asked_holds_nothing_back(self):
        self.free[str(self.dir)] = OSError("no")
        q = self.queue(min_free=1000)
        (job,) = self.add(q, "/files/a.bin")
        q.wait_idle()
        self.assertEqual(job.state, DONE)

    def test_no_size_goes_by_the_limit_alone(self):
        self.set_free(1000)
        q = self.queue(min_free=1000)
        (job,) = self.add(q, "/nolength/a.bin")
        q.wait_idle()
        self.assertEqual(job.state, DONE)

    def test_changing_the_limit_while_downloads_wait(self):
        self.set_free(500)
        q = self.queue(min_free=1000)
        (job,) = self.add(q, "/files/a.bin")
        self.waits(q, job)
        q.set_min_free(0)
        q.wait_idle()
        self.assertEqual((job.state, q.low_space()), (DONE, {}))
        for bad in (-1, 1.5, "5G", True, None):
            with self.assertRaises(ValueError):
                q.set_min_free(bad)

    def test_a_retry_is_not_held(self):
        # Once it runs it finishes, like a download that is running when quiet hours end.
        q = self.queue(retries=3, min_free=1000)
        (job,) = self.add(q, "/resume/big.bin")
        self.until(lambda: job.message.startswith("retry") or job.state == DONE)
        self.set_free(0)
        q.wait_idle()
        self.assertEqual((job.state, job.attempts), (DONE, 2))

    def test_a_full_disk_in_plain_words(self):
        for code in (errno.ENOSPC, errno.EDQUOT):
            with mock.patch.object(
                DownloadQueue, "_take", side_effect=OSError(code, "No space left on device")
            ):
                q = self.queue()
                (job,) = self.add(q, "/files/a.bin")
                q.wait_idle()
            self.assertEqual((job.state, job.message, self.files()), (FAILED, "the disk is full", []))

    def test_the_state_names_the_limit_and_the_drives(self):
        from dlqueue.web import DownloadAPI

        self.set_free(500)
        q = self.queue()
        api = DownloadAPI(q)
        self.assertIsNone(api.state()["download_low_space"])
        q.set_min_free(1000)
        self.assertEqual(api.state()["download_low_space"], {"limit": 1000, "held": 0, "drives": []})
        (job,) = self.add(q, "/files/a.bin")
        self.waits(q, job)
        self.assertEqual(
            api.state()["download_low_space"],
            {"limit": 1000, "held": 1, "drives": [{"mount": "/drive1", "free": 500, "own": True}]},
        )
        self.assertNotIn("_ask_after", api.state()["downloads"][0])
        q.cancel(job.id)
        self.assertEqual(api.state()["download_low_space"]["drives"], [])

    def test_a_real_drive(self):
        mock.patch.stopall()
        drive = space.look(str(self.dir))
        self.assertTrue(drive.free > 0 and Path(drive.mount).is_mount())
        with self.assertRaises(OSError):
            space.look(str(self.dir / "gone"))


class SpeedAndHoursTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.dir = Path(self.tmp.name)
        self.server = FileServer({"big.bin": b"x" * 300_000})
        self.q = None

    def tearDown(self):
        if self.q:
            self.q.shutdown()
        self.server.close()
        self.tmp.cleanup()

    def test_parsing(self):
        from dlqueue.download import parse_hours, parse_size

        self.assertEqual(
            [parse_size(x) for x in ("0", "500", "500K", "5M", "1.5m", "2MB/s", "1G")],
            [0, 500, 512000, 5242880, 1572864, 2097152, 1073741824],
        )
        for bad in ("fast", "-1", "5T", ""):
            with self.assertRaises(ValueError):
                parse_size(bad)
        self.assertEqual(parse_hours("01:00-07:30"), (60, 450))
        self.assertEqual(parse_hours("22:00-06:00"), (1320, 360))
        self.assertEqual(parse_hours("00:00-24:00"), (0, 1440))
        self.assertIsNone(parse_hours(""))
        for bad in ("1-7", "25:00-01:00", "01:00-01:00", "10:61-11:00", "00:00-24:30"):
            with self.assertRaises(ValueError):
                parse_hours(bad)

    def test_in_hours(self):
        from dlqueue.download import in_hours

        def at(h, m=0):
            return time.mktime((2026, 11, 19, h, m, 0, 0, 0, -1))

        self.assertTrue(in_hours(None, at(12)))
        self.assertTrue(in_hours((60, 420), at(3)))
        self.assertFalse(in_hours((60, 420), at(7)))
        self.assertTrue(in_hours((1320, 360), at(23)))  # across midnight
        self.assertTrue(in_hours((1320, 360), at(2)))
        self.assertFalse(in_hours((1320, 360), at(12)))

    def test_speed_limit(self):
        self.q = DownloadQueue(workers=2, timeout=10, retries=0, rate=200_000).start()
        start = time.monotonic()
        self.q.add([self.server.base + "/files/a/big.bin", self.server.base + "/files/b/big.bin"], self.dir)
        self.q.wait_idle()
        took = time.monotonic() - start
        self.assertEqual(sorted(j.state for j in self.q.jobs()), [DONE, DONE])
        # 600 KB at 200 KB/s with up to a second saved up: at least ~2 s, both downloads sharing it
        self.assertGreater(took, 1.8)
        self.assertEqual((self.dir / "big.bin").stat().st_size, 300_000)

    def test_cancel_while_waiting_for_the_limit(self):
        self.q = DownloadQueue(workers=1, timeout=10, retries=0, rate=10_000).start()
        (job,), _ = self.q.add([self.server.base + "/files/a/big.bin"], self.dir)
        deadline = time.monotonic() + 5
        while job.state != "running" and time.monotonic() < deadline:
            time.sleep(0.02)
        time.sleep(0.3)
        self.q.cancel(job.id)
        self.q.wait_idle()
        self.assertEqual(job.state, CANCELLED)
        self.assertEqual(list(self.dir.iterdir()), [])  # the .part is gone

    def test_quiet_hours_hold_new_downloads(self):
        now = time.localtime()
        minute = now.tm_hour * 60 + now.tm_min
        closed = ((minute + 60) % 1440, (minute + 120) % 1440)  # an hour from now, for an hour
        self.q = DownloadQueue(workers=1, timeout=10, retries=0, hours=closed).start()
        (job,), _ = self.q.add([self.server.base + "/files/a/x.bin"], self.dir)
        time.sleep(0.5)
        self.assertEqual(job.state, "queued")
        self.assertTrue(self.q.waiting_for_hours())
        self.q.hours = None  # the window opens: the clock wakes the workers within 30 s; poke now
        with self.q._cond:
            self.q._cond.notify_all()
        self.q.wait_idle()
        self.assertEqual(job.state, DONE)


class AuthForTests(unittest.TestCase):
    """auth_for: the host turns a job's auth_ref into the key at each attempt."""

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.dir = Path(self.tmp.name)
        self.server = FileServer()
        self.q = None

    def tearDown(self):
        if self.q:
            self.q.shutdown()
        self.server.close()
        self.tmp.cleanup()

    def run_one(self, url, auth_for, auth_ref="site", retries=0):
        self.q = DownloadQueue(workers=1, timeout=10, retries=retries, backoff=0, auth_for=auth_for).start()
        (job,), _ = self.q.add([url], self.dir, auth_ref=auth_ref)
        self.q.wait_idle()
        return job

    def test_key_from_the_hook(self):
        seen = []

        def auth_for(job):
            seen.append(job.auth_ref)
            return Auth("bearer", FileServer.KEY)

        job = self.run_one(self.server.base + "/secure/a.zip", auth_for)
        self.assertEqual(job.state, DONE, job.message)
        self.assertEqual(seen, ["site"])
        d = job.to_dict()
        self.assertEqual((d["auth_ref"], d["auth_mode"]), ("site", "none"))
        self.assertNotIn(FileServer.KEY, json.dumps(d))

    def test_called_on_every_attempt_and_kept_on_retry(self):
        calls = []

        def auth_for(job):
            calls.append(job.attempts)
            return None

        job = self.run_one(self.server.base + "/flaky/1/b.zip", auth_for, retries=1)
        self.assertEqual(job.state, DONE, job.message)
        self.assertEqual(len(calls), 2)  # the first try and the retry
        self.assertEqual(job.fresh().auth_ref, "site")

    def test_none_sends_the_jobs_own_auth(self):
        job = self.run_one(self.server.base + "/secure/c.zip", lambda job: None)
        self.assertEqual(job.state, FAILED)
        self.assertIn("401", job.message)

    def test_hook_error_fails_the_download_with_its_message(self):
        def auth_for(job):
            raise ValueError("no key for this site")

        job = self.run_one(self.server.base + "/files/d.zip", auth_for, retries=2)
        self.assertEqual((job.state, job.message), (FAILED, "no key for this site"))

    def test_no_ref_no_call(self):
        called = []
        job = self.run_one(self.server.base + "/files/e.zip", lambda job: called.append(1), auth_ref="")
        self.assertEqual((job.state, called), (DONE, []))

    def test_bad_ref_refused(self):
        self.q = DownloadQueue(workers=1)
        for bad in ("a\nb", "x" * 201):
            with self.assertRaises(ValueError):
                self.q.add([self.server.base + "/files/f.zip"], self.dir, auth_ref=bad)


class UrlForTests(unittest.TestCase):
    """url_for: the host gives the address to fetch at each attempt, and it never shows."""

    SECRET = "s3cretlink"

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.dir = Path(self.tmp.name)
        self.server = FileServer()
        self.q = None

    def tearDown(self):
        if self.q:
            self.q.shutdown()
        self.server.close()
        self.tmp.cleanup()

    def run_url(self, url_for, auth_ref="debrid", retries=0, url="https://example.invalid/d/ABC", **kw):
        q = DownloadQueue(workers=1, timeout=10, retries=retries, backoff=0, url_for=url_for, **kw)
        self.q, self.seen = q, []
        q.on_change = lambda j: self.seen.append(json.dumps(j.to_dict()))
        q.start()
        (job,), _ = q.add([url], self.dir, auth_ref=auth_ref)
        q.wait_idle()
        self.assertNotIn(self.SECRET, "".join(self.seen) + json.dumps(job.to_dict()) + repr(job))
        return job

    def test_fetches_the_given_address_without_a_key(self):
        asked = []

        def auth_for(job):
            asked.append(job.id)
            return Auth("bearer", FileServer.KEY)

        job = self.run_url(
            lambda j: f"{self.server.base}/files/Show%2001.zip?t={self.SECRET}", auth_for=auth_for
        )
        self.assertEqual(job.state, DONE, job.message)
        self.assertEqual((job.url, job.filename), ("https://example.invalid/d/ABC", "Show 01.zip"))
        self.assertEqual(asked, [])

    def test_asked_again_at_each_attempt(self):
        calls = []

        def url_for(job):
            calls.append(job.attempts)
            return f"{self.server.base}/flaky/1/b.zip?t={self.SECRET}"

        self.assertEqual(self.run_url(url_for, retries=1).state, DONE)
        self.assertEqual(calls, [1, 2])

    def test_failures_never_name_the_address(self):
        s = self.SECRET
        for given, message in (
            (f"{self.server.base}/secure/{s}.zip", "HTTP 401 from the file's server"),
            (f"http://127.0.0.1:1/{s}", "the connection failed"),
            (f"http://127.0.0.1:1/{s} x", "the connection failed"),  # http.client repeats this one
            (f"ftp://127.0.0.1/{s}", "the link for this download isn't an http(s) address"),
            (f"http://127.0.0.1:{s}/a", "the connection failed"),
        ):
            with self.subTest(given):
                job = self.run_url(lambda j, given=given: given)
                self.assertEqual((job.state, job.message), (FAILED, message))
                self.q.shutdown()

    def test_a_later_attempt(self):
        def url_for(job):
            if job.attempts == 1:
                raise TryLater("the service is busy", 0)
            return self.server.base + "/files/a.zip"

        job = self.run_url(url_for, retries=1)
        self.assertEqual(job.state, DONE)
        self.assertTrue(any("the service is busy" in x for x in self.seen))

    def test_a_refusal_fails_with_its_message(self):
        def url_for(job):
            raise ValueError("the service doesn't have this file")

        job = self.run_url(url_for, retries=3)
        self.assertEqual(
            (job.state, job.message, job.attempts), (FAILED, "the service doesn't have this file", 1)
        )

    def test_none_and_no_ref_fetch_the_url_itself(self):
        url = self.server.base + "/files/e.zip"
        self.assertEqual(self.run_url(lambda j: None, url=url).state, DONE)
        self.q.shutdown()
        self.assertEqual(self.run_url(lambda j: 1 / 0, auth_ref="", url=url).state, DONE)


class LaneTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.dir = Path(self.tmp.name)
        self.server = FileServer()
        self.q = None

    def tearDown(self):
        if self.q:
            self.q.shutdown()
        self.server.close()
        self.tmp.cleanup()

    def folder(self, name):
        d = self.dir / name
        d.mkdir()
        return d

    def slow(self, folder, lane=""):
        (job,), _ = self.q.add([self.server.base + "/slow"], self.folder(folder), lane=lane)
        return job

    def wait_running(self, *jobs):
        deadline = time.monotonic() + 10
        while any(j.state != "running" for j in jobs) and time.monotonic() < deadline:
            time.sleep(0.02)
        self.assertEqual([j.state for j in jobs], ["running"] * len(jobs))

    def closed_hours(self):
        now = time.localtime()
        minute = now.tm_hour * 60 + now.tm_min
        return ((minute + 60) % 1440, (minute + 120) % 1440)  # an hour from now, for an hour

    def test_paused_lane_holds_its_downloads(self):
        self.q = DownloadQueue(workers=1, timeout=10, retries=0, lanes=[Lane("manga", workers=1)]).start()
        self.q.set_lane_paused("manga", True)
        m, d = self.slow("m", "manga"), self.slow("d")
        self.wait_running(d)  # the default lane isn't held up
        time.sleep(0.3)
        self.assertEqual(m.state, "queued")
        self.assertTrue(self.q.lanes_state()[0]["paused"])
        self.q.set_lanes([Lane("manga", workers=2)])  # a kept lane stays paused
        time.sleep(0.3)
        self.assertEqual(m.state, "queued")
        self.q.set_lane_paused("manga", False)
        self.wait_running(m)
        self.assertFalse(self.q.lanes_state()[0]["paused"])
        with self.assertRaisesRegex(ValueError, "no download lane 'books'"):
            self.q.set_lane_paused("books", True)

    def test_removing_a_paused_lane_lets_its_downloads_run(self):
        self.q = DownloadQueue(workers=1, timeout=10, retries=0, lanes=[Lane("manga")]).start()
        self.q.set_lane_paused("manga", True)
        m = self.slow("m", "manga")
        time.sleep(0.3)
        self.assertEqual(m.state, "queued")
        self.q.set_lanes([])
        self.wait_running(m)
        self.q.set_lanes([Lane("manga")])
        self.assertFalse(self.q.lanes_state()[0]["paused"])  # a new lane of the same name starts unpaused

    def fair_order(self, fair):
        self.q = DownloadQueue(workers=2, timeout=10, retries=0, fair=fair)
        self.q.set_paused(True)
        other = self.server.base.replace("127.0.0.1", "localhost")
        a = [self.q.add([self.server.base + "/slow"], self.folder(f"{fair}a{i}"))[0][0] for i in range(3)]
        (b,), _ = self.q.add([other + "/slow"], self.folder(f"{fair}b"))
        self.q.start()
        self.q.set_paused(False)
        return a, b

    def test_fair_takes_turns_between_sites(self):
        a, b = self.fair_order(True)
        self.wait_running(a[0], b)
        time.sleep(0.3)
        self.assertEqual([x.state for x in a[1:]], ["queued", "queued"])

    def test_without_fair_first_queued_first_started(self):
        a, b = self.fair_order(False)
        self.wait_running(a[0], a[1])
        time.sleep(0.3)
        self.assertEqual(b.state, "queued")

    def test_lanes_have_their_own_slots(self):
        self.q = DownloadQueue(workers=1, timeout=10, retries=0, lanes=[Lane("manga", workers=2)]).start()
        default, m1, m2 = self.slow("d"), self.slow("m1", "manga"), self.slow("m2", "manga")
        self.wait_running(default, m1, m2)  # the default lane's one slot doesn't hold up the lane
        m3, d2 = self.slow("m3", "manga"), self.slow("d2")
        time.sleep(0.4)
        self.assertEqual((m3.state, d2.state), ("queued", "queued"))  # each lane is full
        lanes = {x["name"]: x for x in self.q.lanes_state()}
        self.assertEqual((lanes["manga"]["running"], lanes["manga"]["queued"]), (2, 1))
        self.assertEqual((m1.lane, default.lane), ("manga", ""))
        self.q.cancel_all()
        self.q.wait_idle()

    def test_lane_hours_hold_only_that_lane(self):
        lane = Lane("night", workers=1, hours=self.closed_hours())
        self.q = DownloadQueue(workers=1, timeout=10, retries=0, lanes=[lane]).start()
        (night,), _ = self.q.add([self.server.base + "/files/a/x.bin"], self.folder("n"), lane="night")
        (day,), _ = self.q.add([self.server.base + "/files/a/y.bin"], self.folder("d"))
        deadline = time.monotonic() + 10
        while day.state != DONE and time.monotonic() < deadline:
            time.sleep(0.02)
        self.assertEqual((day.state, night.state), (DONE, "queued"))
        self.assertTrue(self.q.lanes_state()[0]["waiting"])
        self.assertFalse(self.q.waiting_for_hours())
        self.q.set_lanes([Lane("night", workers=1)])  # no hours of its own: the queue's (none)
        self.q.wait_idle()
        self.assertEqual(night.state, DONE)

    def test_lane_without_hours_follows_the_queue(self):
        self.q = DownloadQueue(workers=1, timeout=10, retries=0, hours=self.closed_hours(), lanes=[Lane("a")])
        self.q.start()
        (job,), _ = self.q.add([self.server.base + "/files/a/x.bin"], self.folder("a"), lane="a")
        time.sleep(0.4)
        self.assertEqual(job.state, "queued")
        self.assertTrue(self.q.lanes_state()[0]["waiting"])

    def test_removed_lane_runs_in_the_default_lane(self):
        self.q = DownloadQueue(workers=1, timeout=10, retries=0, lanes=[Lane("a", hours=self.closed_hours())])
        self.q.start()
        (job,), _ = self.q.add([self.server.base + "/files/a/x.bin"], self.folder("a"), lane="a")
        time.sleep(0.3)
        self.assertEqual(job.state, "queued")
        self.q.set_lanes([])
        self.q.wait_idle()
        self.assertEqual(job.state, DONE)
        with self.assertRaisesRegex(ValueError, "no download lane"):
            self.q.add([self.server.base + "/files/a/z.bin"], self.dir, lane="a")

    def test_set_lanes_adds_threads_and_keeps_budgets(self):
        self.q = DownloadQueue(workers=1, timeout=10, retries=0).start()

        def threads():
            return sum(t.name.startswith("download-") and t.name[9:].isdigit() for t in self.q._threads)

        self.assertEqual(threads(), 1)
        self.q.set_lanes([Lane("a", workers=3, rate=1000), Lane("b", workers=2)])
        self.assertEqual(threads(), 6)
        budget = self.q._lane_limiters["a"]
        self.q.set_lanes([Lane("a", workers=1, rate=5000)])
        self.assertEqual(threads(), 6)  # spare threads wait; the lane's count is what limits it
        self.assertIs(self.q._lane_limiters["a"], budget)
        self.assertEqual(budget.rate, 5000)
        self.assertNotIn("b", self.q._lane_limiters)

    def test_retry_keeps_the_lane(self):
        self.q = DownloadQueue(workers=1, timeout=10, retries=0, lanes=[Lane("a")]).start()
        (job,), _ = self.q.add([self.server.base + "/always500"], self.folder("a"), lane="a")
        self.q.wait_idle()
        self.assertEqual(job.state, FAILED)
        self.q.retry(job.id)
        self.assertEqual(self.q._jobs[job.id].lane, "a")

    def test_lane_checks(self):
        for bad in (
            dict(name=""),
            dict(name="x" * 41),
            dict(name="a\nb"),
            dict(name="a", workers=0),
            dict(name="a", workers=17),
            dict(name="a", workers=True),
            dict(name="a", rate=-1),
        ):
            with self.subTest(bad=bad), self.assertRaises(ValueError):
                Lane(**bad)
        q = DownloadQueue()
        with self.assertRaisesRegex(ValueError, "different"):
            q.set_lanes([Lane("A"), Lane("a")])
        self.assertEqual(Lane("  b  ").name, "b")


class RangeTests(unittest.TestCase):
    def test_expand_ranges(self):
        from dlqueue.web import expand_ranges

        self.assertEqual(
            expand_ranges(["http://x/c{1..3}.zip"]), ["http://x/c1.zip", "http://x/c2.zip", "http://x/c3.zip"]
        )
        self.assertEqual(
            expand_ranges(["http://x/v{08..10}.cbz"]),
            ["http://x/v08.cbz", "http://x/v09.cbz", "http://x/v10.cbz"],
        )
        self.assertEqual(expand_ranges(["http://x/a.zip"]), ["http://x/a.zip"])
        for bad in (
            ["http://x/{1..2}/{3..4}"],
            ["http://x/{5..1}"],
            ["http://x/{1..501}"],
            ["http://x/{1..300}", "http://x/{1..300}"],
        ):
            with self.assertRaises(ValueError):
                expand_ranges(bad)


if __name__ == "__main__":
    unittest.main()
