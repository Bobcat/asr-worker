from __future__ import annotations

import json
import tempfile
import time
import unittest
from pathlib import Path
from unittest.mock import Mock, patch

from asr_pool_api import ASRPoolError

from app.queue.fs import _queue_root_from_base, job_paths_from_dir
from app.remote.asr_bridge import fetch_remote_pending_status
from app.worker.coordination import loop
from app.worker.coordination.events import WorkerEventBus, WorkerEventType
from app.worker.coordination.loop import (
  _handle_completion_event,
  _recover_running_jobs_to_inbox,
  _WorkerLoopCounters,
)
from app.worker.coordination.ops import WorkerOpsWindows
from app.worker.pending import poll_pending_jobs
from app.worker.runtime import PendingWorkerJob
from app.worker.submit import _prepare_worker_job_for_submit, handle_submit_result


class DeliveryTests(unittest.TestCase):
  def setUp(self):
    tmp = tempfile.TemporaryDirectory()
    self.addCleanup(tmp.cleanup)
    self.queue = _queue_root_from_base(Path(tmp.name))
    self.job = job_paths_from_dir(self.queue.running / "job", queue_root=self.queue)
    self.input = self.job.dir / "snippet" / "audio.mp3"
    self.input.parent.mkdir(parents=True)
    self.input.write_bytes(b"playable")
    self.job.status_path.write_text("{}")
    self.config = {
      "input": {"audio_relpath": "snippet/audio.mp3", "duration_ms": 1000},
      "request": {"initial_prompt": "sensitive prompt"},
      "worker_features": {"write_status_json": True, "download_srt": True, "include_runtime_meta": True},
      "outputs": {"srt_relpath": "whisperx/audio.srt"},
    }
    self.task = PendingWorkerJob(
      job=self.job, job_cfg=self.config, job_t0_mono=time.monotonic(), request_id="job",
      srt_output_path=self.job.dir / "whisperx/audio.srt", features=self.config["worker_features"],
    )
    self.pending = {"job": self.task}
    self.complete = {
      "request_id": "job", "state": "completed",
      "response": {"ok": True, "effective_options": {"initial_prompt_chars": 16, "initial_prompt_words": 2}},
    }
    self.client = Mock()
    client_patch = patch("app.remote.asr_bridge._client", return_value=self.client)
    client_patch.start()
    self.addCleanup(client_patch.stop)

  def deliver(self, event):
    return _handle_completion_event(
      event=event, pending=self.pending, counters=_WorkerLoopCounters(), windows=WorkerOpsWindows(), window_s=60,
    )

  def poll(self, rows):
    with patch("app.worker.pending.fetch_remote_pending_status", return_value=rows):
      return poll_pending_jobs(consumer_id="worker", pending=self.pending, poll_state={})

  def test_missed_completion_then_duplicate_and_transient_download_error(self):
    calls = []

    def download(*, dst_path, **_):
      calls.append(dst_path)
      if len(calls) == 1:
        dst_path.with_suffix(".srt.tmp").write_bytes(b"partial")
        raise ASRPoolError(code="IO", message="retry", retryable=True)
      dst_path.write_bytes(b"complete")
      return dst_path

    self.client.download_srt.side_effect = download
    with patch("app.remote.asr_bridge.time.sleep"):
      self.assertTrue(self.deliver(self.poll([self.complete])[0]))
    self.assertFalse(self.deliver(self.complete))
    self.assertEqual(len(calls), 2)
    done = self.queue.done / "job"
    self.assertEqual((done / "snippet/audio.mp3").read_bytes(), b"playable")
    self.assertEqual((done / "whisperx/audio.srt").read_bytes(), b"complete")
    self.assertEqual(json.loads((done / "status.json").read_text())["asr_initial_prompt_words"], 2)
    self.assertFalse(list(done.glob(".asr-download-*")))

  def test_poll_outage_is_not_expiry_and_missing_needs_confirmation(self):
    self.client.get_request_statuses.side_effect = ASRPoolError(code="IO", message="offline")
    self.assertIsNone(fetch_remote_pending_status(consumer_id="worker", request_ids=["job"]))
    self.assertEqual(self.poll(None), [])
    self.assertEqual(self.poll([]), [])
    self.assertEqual(self.poll([{"request_id": "job", "state": "running"}]), [])
    self.assertEqual(self.poll([]), [])
    self.assertEqual(self.poll(None), [])
    event = self.poll([])[0]
    self.assertEqual(event["error"]["code"], "ASR_RESULT_UNAVAILABLE")
    self.assertTrue(self.deliver(event))
    self.assertTrue((self.queue.error / "job/snippet/audio.mp3").exists())
    self.client.download_srt.assert_not_called()

  def test_permanent_failure_preserves_existing_artifacts(self):
    self.task.srt_output_path.parent.mkdir()
    self.task.srt_output_path.write_text("existing")

    def fail(*, dst_path, **_):
      dst_path.with_suffix(".srt.tmp").write_bytes(b"partial")
      raise ASRPoolError(code="MISSING", message="expired", retryable=False, details={"http_status": 404})

    self.client.download_srt.side_effect = fail
    self.assertTrue(self.deliver(self.complete))
    self.client.download_srt.assert_called_once()
    error = self.queue.error / "job"
    self.assertEqual((error / "whisperx/audio.srt").read_text(), "existing")
    self.assertFalse(list(error.glob(".asr-download-*")))
    self.assertFalse(self.queue.done.exists())

  def test_interrupted_download_cleanup_on_requeue_preserves_links_and_client_files(self):
    scratch = self.job.dir / (".asr-download-" + "a" * 32)
    scratch.mkdir()
    (scratch / "result.srt.tmp").write_bytes(b"partial")
    other = self.job.dir / (".asr-download-" + "b" * 32)
    other.mkdir()
    (other / "original").write_text("client")
    link = self.job.dir / (".asr-download-" + "c" * 32)
    target = self.queue.base / "outside"
    target.mkdir()
    (target / "result.srt").write_text("keep")
    link.symlink_to(target)
    self.assertEqual(_recover_running_jobs_to_inbox(queue_root=self.queue), 1)
    inbox = self.queue.inbox / "job"
    self.assertFalse((inbox / scratch.name).exists())
    self.assertTrue((inbox / other.name / "original").exists())
    self.assertEqual((target / "result.srt").read_text(), "keep")
    self.assertTrue((inbox / "snippet/audio.mp3").exists())

  def test_batched_polls_and_no_cross_job_delivery(self):
    self.pending = {str(i): PendingWorkerJob(job=self.job, job_cfg={}, job_t0_mono=0) for i in range(201)}
    with patch("app.worker.pending.fetch_remote_pending_status", return_value=[self.complete]) as fetch:
      self.assertEqual(poll_pending_jobs(consumer_id="worker", pending=self.pending, poll_state={}), [])
    self.assertEqual([len(c.kwargs["request_ids"]) for c in fetch.call_args_list], [200, 1])

  def test_idempotent_submit_downloads_empty_srt_without_logging_prompt(self):
    def download(*, dst_path, allow_empty, **_):
      self.assertTrue(allow_empty)
      dst_path.touch()
      return dst_path

    self.client.download_srt.side_effect = download
    result = {"ok": True, "request_id": "job", "submit_lifecycle": self.complete}
    with patch("app.worker.submit.submit_remote_pool_request", return_value=result):
      submit = _prepare_worker_job_for_submit(pending=self.task, consumer_id="worker")
    self.assertNotIn("sensitive prompt", self.job.log_path.read_text())
    self.assertTrue(handle_submit_result(payload={"pending": self.task, "submit": submit}, pending={}))
    self.assertEqual((self.queue.done / "job/whisperx/audio.srt").read_bytes(), b"")

  def test_srt_cannot_overwrite_input(self):
    self.config["outputs"]["srt_relpath"] = self.config["input"]["audio_relpath"]
    with self.assertRaisesRegex(RuntimeError, "conflicts"):
      _prepare_worker_job_for_submit(pending=self.task, consumer_id="worker")
    self.assertEqual(self.input.read_bytes(), b"playable")

  @staticmethod
  def download_ok(*, dst_path, **_):
    dst_path.write_text("recovered")
    return dst_path

  def test_incomplete_poll_waits_for_stream_and_preserves_input(self):
    for response in (None, {}):
      self.assertEqual(self.poll([{"state": "completed", "request_id": "job", "response": response}]), [])
    self.assertIs(self.pending["job"], self.task)
    self.client.download_srt.assert_not_called()
    self.client.download_srt.side_effect = self.download_ok
    self.assertTrue(self.deliver(self.complete))
    self.assertEqual((self.queue.done / "job/snippet/audio.mp3").read_bytes(), b"playable")

  def test_outage_then_next_poll_downloads_once_without_resubmitting(self):
    self.client.download_srt.side_effect = ASRPoolError(code="IO", message="retry", retryable=True)
    with patch("app.remote.asr_bridge.time.sleep"), patch("app.remote.asr_bridge._retry_attempts", return_value=3):
      self.assertFalse(self.deliver(self.complete))
    self.assertEqual(self.client.download_srt.call_count, 3)
    self.assertIs(self.pending["job"], self.task)
    self.assertTrue(self.input.exists())
    self.assertFalse(list(self.job.dir.glob(".asr-download-*")))
    self.assertFalse(self.queue.error.exists())
    self.assertEqual(self.poll(None), [])
    self.client.download_srt.side_effect = self.download_ok
    self.assertTrue(self.deliver(self.poll([self.complete])[0]))
    self.assertFalse(self.deliver(self.complete))
    self.assertEqual(self.client.download_srt.call_count, 4)
    self.client.submit_audio.assert_not_called()
    self.assertEqual((self.queue.done / "job/whisperx/audio.srt").read_text(), "recovered")

  def test_retryable_download_on_idempotent_submit_waits_until_confirmed_expiry(self):
    self.client.download_srt.side_effect = ASRPoolError(code="DOWN", message="down", details={"http_status": 503})
    self.pending.clear()
    payload = {"pending": self.task, "submit": {"request_id": "job", "submit_lifecycle": self.complete}}
    with patch("app.remote.asr_bridge.time.sleep"):
      self.assertTrue(handle_submit_result(payload=payload, pending=self.pending))
    self.assertIs(self.pending["job"], self.task)
    self.assertEqual(self.poll([]), [])
    self.assertTrue(self.deliver(self.poll([])[0]))
    self.assertFalse(self.pending)
    status = json.loads((self.queue.error / "job/status.json").read_text())
    self.assertIn("ASR_RESULT_UNAVAILABLE", status["error"])

  def test_scratch_permission_error_does_not_block_safe_requeue(self):
    with patch.object(loop, "cleanup_interrupted_downloads", side_effect=PermissionError("sensitive path")), \
            patch("builtins.print") as log:
      self.assertEqual(_recover_running_jobs_to_inbox(queue_root=self.queue), 1)
    self.assertIn("startup_download_cleanup_failed", str(log.call_args_list))
    self.assertNotIn("sensitive path", str(log.call_args_list))
    self.assertTrue((self.queue.inbox / "job/snippet/audio.mp3").exists())

  def test_recovery_never_writes_through_symlinked_job(self):
    external = self.queue.base / "external"
    self.job.dir.rename(external)
    self.job.dir.symlink_to(external, target_is_directory=True)
    self.assertEqual(_recover_running_jobs_to_inbox(queue_root=self.queue), 0)
    self.assertEqual((external / "status.json").read_text(), "{}")
    self.assertFalse((self.queue.inbox / "job").exists())

  def test_feed_reset_polls_immediately_even_after_transport_error(self):
    cfg = loop.WorkerCoordinatorConfig(
      queue_root=self.queue, consumer_id="worker", max_outstanding=1, inbox_debounce_ms=1,
      tick_interval_s=0.1, metrics_log_interval_s=60, pending_status_poll_s=600, ops_enabled=False,
      ops_host="127.0.0.1", ops_port=0, ops_window_s=60, ops_running_stuck_threshold_s=60,
    )
    bus = WorkerEventBus()
    bus.put(WorkerEventType.SUBMIT_RESULT, {"pending": self.task, "submit": {"request_id": "job"}})
    bus.put(WorkerEventType.FEED_RESET, {"old_feed_id": "old", "new_feed_id": "new"})
    bus.put(WorkerEventType.SHUTDOWN)
    self.client.download_srt.side_effect = self.download_ok
    with patch.object(loop, "_start_worker_runtime", return_value=Mock(event_bus=bus)), \
            patch.object(loop, "_stop_worker_runtime"), patch.object(loop, "_recover_running_jobs_to_inbox", return_value=0), \
            patch("app.worker.pending.fetch_remote_pending_status", side_effect=[None, [self.complete]]) as fetch:
      self.assertEqual(loop.run_worker_loop(cfg), 0)
    self.assertEqual(fetch.call_count, 2)
    self.client.download_srt.assert_called_once()
    self.assertTrue((self.queue.done / "job/whisperx/audio.srt").is_file())
