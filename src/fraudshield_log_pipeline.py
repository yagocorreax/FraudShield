"""Durable object-backed log processing with SQS retries and reconciliation."""

from __future__ import annotations

import hashlib
import json
import time
from dataclasses import dataclass
from typing import Protocol

import boto3


class ObjectStore(Protocol):
    def put(self, key: str, body: bytes) -> None: ...
    def get(self, key: str) -> bytes: ...
    def list_keys(self, prefix: str) -> list[str]: ...


class Queue(Protocol):
    def send(self, body: str) -> None: ...
    def receive(self) -> tuple[str, str] | None: ...
    def delete(self, receipt: str) -> None: ...


@dataclass(frozen=True)
class LogReference:
    key: str
    sha256: str

    def encode(self) -> str:
        return json.dumps({"key": self.key, "sha256": self.sha256}, sort_keys=True)


class LogPipeline:
    def __init__(
        self, store: ObjectStore, queue: Queue, curated_prefix: str = "logs/curated/"
    ) -> None:
        self.store, self.queue, self.curated_prefix = store, queue, curated_prefix

    def ingest(self, key: str, body: bytes) -> None:
        self.store.put(key, body)
        ref = LogReference(key, hashlib.sha256(body).hexdigest())
        self.queue.send(ref.encode())

    def reconcile(self, raw_prefix: str = "logs/raw/") -> int:
        """Re-enqueue raw objects lacking a matching curated marker, idempotently."""
        curated = set(self.store.list_keys(self.curated_prefix))
        sent = 0
        for key in self.store.list_keys(raw_prefix):
            marker = self.curated_prefix + hashlib.sha256(key.encode()).hexdigest() + ".jsonl"
            if marker not in curated:
                body = self.store.get(key)
                # Skip terminally invalid objects during later scans. The DLQ
                # retains the original reference for investigation.
                try:
                    for line in body.splitlines():
                        if line.strip():
                            json.loads(line)
                except (json.JSONDecodeError, UnicodeDecodeError):
                    continue
                self.queue.send(LogReference(key, hashlib.sha256(body).hexdigest()).encode())
                sent += 1
        return sent

    def process_one(self, max_attempts: int = 3, backoff_seconds: float = 0.0) -> bool:
        item = self.queue.receive()
        if item is None:
            return False
        body, receipt = item
        ref = json.loads(body)
        try:
            raw = self.store.get(ref["key"])
            if hashlib.sha256(raw).hexdigest() != ref["sha256"]:
                raise ValueError("raw object checksum mismatch")
            lines = [line for line in raw.splitlines() if line.strip()]
            parsed = [json.loads(line) for line in lines]
            normalized = b"".join(
                (json.dumps(row, sort_keys=True, separators=(",", ":")) + "\n").encode()
                for row in parsed
            )
            marker = (
                self.curated_prefix + hashlib.sha256(ref["key"].encode()).hexdigest() + ".jsonl"
            )
            self.store.put(marker, normalized)
            self.queue.delete(receipt)
        except Exception:
            # Keep the message unacknowledged. SQS visibility timeout makes it
            # available for retry; ElasticMQ redrive moves it to its DLQ after
            # maxReceiveCount. Never manually republish to the source queue.
            if backoff_seconds:
                time.sleep(backoff_seconds)
        return True


class S3ObjectStore:
    """S3-compatible object storage adapter (SeaweedFS in local compose)."""

    def __init__(self, endpoint_url: str, bucket: str, access_key: str, secret_key: str) -> None:
        self.client = boto3.client("s3", endpoint_url=endpoint_url, region_name="us-east-1",
                                   aws_access_key_id=access_key, aws_secret_access_key=secret_key)
        self.bucket = bucket

    def ensure_bucket(self) -> None:
        if self.bucket not in {b["Name"] for b in self.client.list_buckets().get("Buckets", [])}:
            self.client.create_bucket(Bucket=self.bucket)

    def put(self, key: str, body: bytes) -> None:
        self.client.put_object(Bucket=self.bucket, Key=key, Body=body)

    def get(self, key: str) -> bytes:
        return self.client.get_object(Bucket=self.bucket, Key=key)["Body"].read()

    def list_keys(self, prefix: str) -> list[str]:
        pages = self.client.get_paginator("list_objects_v2").paginate(
            Bucket=self.bucket, Prefix=prefix
        )
        return [obj["Key"] for page in pages for obj in page.get("Contents", [])]


class SqsQueue:
    """ElasticMQ queue adapter with native redrive policy for terminal failures."""

    def __init__(self, endpoint_url: str, queue_name: str = "logs-processing") -> None:
        self.client = boto3.client("sqs", endpoint_url=endpoint_url, region_name="us-east-1",
                                   aws_access_key_id="x", aws_secret_access_key="x")
        self.queue_url = self.client.get_queue_url(QueueName=queue_name)["QueueUrl"]

    def send(self, body: str) -> None:
        self.client.send_message(QueueUrl=self.queue_url, MessageBody=body)

    def receive(self) -> tuple[str, str] | None:
        result = self.client.receive_message(QueueUrl=self.queue_url, WaitTimeSeconds=1,
                                             VisibilityTimeout=5, MaxNumberOfMessages=1)
        messages = result.get("Messages", [])
        return (messages[0]["Body"], messages[0]["ReceiptHandle"]) if messages else None

    def delete(self, receipt: str) -> None:
        self.client.delete_message(QueueUrl=self.queue_url, ReceiptHandle=receipt)
