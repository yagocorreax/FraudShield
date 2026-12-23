import json

from fraudshield_log_pipeline import LogPipeline


class MemoryStore:
    def __init__(self):
        self.objects = {}

    def put(self, key, body):
        self.objects[key] = body

    def get(self, key):
        return self.objects[key]

    def list_keys(self, prefix):
        return [key for key in self.objects if key.startswith(prefix)]


class MemoryQueue:
    def __init__(self):
        self.items = []

    def send(self, body):
        self.items.append((body, f"r{len(self.items)}"))

    def receive(self):
        return self.items.pop(0) if self.items else None

    def delete(self, receipt):
        pass


def test_processes_json_lines_and_reconciliation_is_idempotent():
    store, queue = MemoryStore(), MemoryQueue()
    pipeline = LogPipeline(store, queue)
    pipeline.ingest("logs/raw/one.jsonl", b'{"event":"ok"}\n')
    assert pipeline.process_one()
    assert len(store.list_keys("logs/curated/")) == 1
    assert pipeline.reconcile() == 0


def test_reconciliation_recovers_raw_object_without_curated_marker():
    store, queue = MemoryStore(), MemoryQueue()
    pipeline = LogPipeline(store, queue)
    store.put("logs/raw/orphan.jsonl", b'{"event":"recovered"}\n')
    assert pipeline.reconcile() == 1
    assert pipeline.process_one()
    assert len(store.list_keys("logs/curated/")) == 1


def test_invalid_log_is_left_unacknowledged_for_queue_redrive():
    store, queue = MemoryStore(), MemoryQueue()
    pipeline = LogPipeline(store, queue)
    pipeline.ingest("logs/raw/bad.jsonl", b"not-json\n")
    assert pipeline.process_one(max_attempts=1)
    assert queue.items == []
