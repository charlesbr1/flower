"""Small synchronous adapter for the Flower v1 call and queue protocols."""

import http.client
import json
import os
import threading
import time
import uuid
from urllib.parse import urlsplit


class FlowerError(RuntimeError):
    def __init__(self, code, message):
        super().__init__(f"{code}: {message}")
        self.code = code


class Flower:
    """One reusable HTTP connection per thread. Callers own business retries."""

    def __init__(self, subject="operator", token=None):
        self.url = urlsplit(os.environ.get("FLOWER_URL", "http://127.0.0.1:8080"))
        if self.url.scheme not in ("http", "https") or not self.url.hostname:
            raise ValueError("FLOWER_URL must be an HTTP(S) endpoint")
        self.token = token if token is not None else os.environ.get("FLOWER_TOKEN")
        self.db = os.environ.get("FLOWER_DB", "deliveries")
        self.module = os.environ.get("FLOWER_MODULE", "delivery")
        self.subject = subject
        self.local = threading.local()

    def post(self, path, body):
        connection = getattr(self.local, "connection", None)
        if connection is None:
            transport = (http.client.HTTPSConnection if self.url.scheme == "https"
                         else http.client.HTTPConnection)
            connection = transport(self.url.hostname, self.url.port, timeout=30)
            self.local.connection = connection
        headers = {"Content-Type": "application/json"}
        if self.token:
            headers["Authorization"] = f"Bearer {self.token}"
        try:
            connection.request("POST", path, json.dumps(body, allow_nan=False).encode(), headers)
            reply = connection.getresponse()
            result = json.loads(reply.read())
        except (OSError, ValueError, http.client.HTTPException):
            connection.close()
            self.local.connection = None
            raise
        if not result.get("ok"):
            raise FlowerError(result.get("code", f"HTTP_{reply.status}"),
                              result.get("message", "Request failed"))
        return result

    def _call(self, path, name, args, **extra):
        body = {"db": self.db, "module": self.module, "name": name,
                "args": {} if args is None else args, "principal": {"subject": self.subject}}
        return self.post(path, dict(body, **extra))["value"]

    def query(self, name, args=None):
        # A concurrent commit can invalidate the server's query snapshot. The
        # guest still checks the requested generation and position on every retry.
        for attempt in range(6):
            try:
                return self._call("/v1/query", name, args)
            except FlowerError as exc:
                if exc.code != "stale_replica" or attempt == 5:
                    raise
                time.sleep(.01 * 2 ** attempt)

    def mutate(self, name, args=None, request_id=None):
        return self._call("/v1/mutate", name, args,
                          idempotency_key=request_id or str(uuid.uuid4()))

    def poll(self, queue, owner, limit, lease_ms):
        return self.post("/v1/queue/poll", {"db": self.db, "queue": queue, "owner": owner,
                                            "limit": limit, "lease_ms": lease_ms})["items"]

    def complete(self, queue, id, token):
        self.post("/v1/queue/complete", {"db": self.db, "queue": queue, "id": id, "token": token})

    def release(self, queue, id, token, delay_ms=0):
        self.post("/v1/queue/release", {"db": self.db, "queue": queue, "id": id, "token": token,
                                        "delay_ms": delay_ms})


if __name__ == "__main__":
    import argparse
    parser = argparse.ArgumentParser(description="Submit mark delivered through the trusted gateway.")
    parser.add_argument("command_id", help="Stable identity retained by the application across retries")
    parser.add_argument("id", help="Delivery identity")
    args = parser.parse_args()
    try:
        print(json.dumps(Flower("delivery").mutate("mark", vars(args))))
    except (FlowerError, OSError) as exc:
        raise SystemExit(str(exc))
