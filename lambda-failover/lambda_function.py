"""
MDSS event-based RTP forwarder with endpoint availability check and failover.

S3 event -> Lambda -> first healthy MDSS target (ordered list) -> /api/webhook/realtime

Configuration (Lambda environment variables)
  MDSS_TARGETS      JSON list, ordered by preference (first = primary); names must be unique:
                    [{"name": "use1", "base_url": "https://mdss-use1.example.com",
                      "storage_client_id": "<id on that instance>",
                      "api_key": "<key>"                      # or:
                      "api_key_secret_arn": "arn:aws:secretsmanager:..."  # plain-string secret
                      "scan_id": "<optional, only for partition scans>"},
                     {"name": "use2", ...}]
  HEALTH_PATH       default /api/health        (unauthenticated apigateway endpoint)
  HEALTH_TIMEOUT    seconds, default 3
  HEALTH_CACHE_TTL  seconds a health result is reused by a warm container, default 15
  SEND_TIMEOUT      seconds, default 10
  FAILOVER_ON_4XX   default true: a target that rejects the event with HTTP 4xx (Real-Time
                    Processing not enabled, licence not valid, unknown storage, bad key) is
                    skipped and the next target is tried. Set to false to stop at the 4xx.
  LOG_LEVEL         default INFO

Failover rules
  * Targets are tried in order, unhealthy ones are skipped; the primary is used again as
    soon as it passes the check (no manual failback).
  * Connection error / timeout / HTTP 5xx on send  -> try the next target.
  * HTTP 4xx on send -> the target answered but cannot take the event (for example the
    Real-Time scan is stopped or the licence is not valid). Logged as an error naming the
    target, then the next target is tried (FAILOVER_ON_4XX=false restores "stop here").
    /api/health does not see these states: it answers 200 as long as the API gateway runs.
  * Time budget: every health check and send is capped so that all targets can be tried
    before the Lambda timeout. A function timeout below the configured timeouts (the AWS
    default is 3 s) is logged as a warning instead of ending in a silent "Task timed out".
  * If any record fails, the function raises after processing all records, so Lambda's
    async retry (and a DLQ/destination, if configured) re-delivers the event.

Extending
  * Extra availability checks: write `def check_xxx(target, timeout) -> (ok, detail)` and add it to
    CHECKS. A target is healthy only if every check passes.
  * Extra failover logic: change `order_targets` (e.g. weighted, latency based, per-bucket).
  * Extra targets: append to MDSS_TARGETS, no code change.
"""
import http.client
import json
import logging
import os
import socket
import threading
import time
from urllib.parse import unquote_plus, urlsplit

log = logging.getLogger()
log.setLevel(os.getenv("LOG_LEVEL", "INFO"))

HEALTH_PATH = os.getenv("HEALTH_PATH", "/api/health")
HEALTH_TIMEOUT = float(os.getenv("HEALTH_TIMEOUT", "3"))
HEALTH_CACHE_TTL = float(os.getenv("HEALTH_CACHE_TTL", "15"))
SEND_TIMEOUT = float(os.getenv("SEND_TIMEOUT", "10"))
FAILOVER_ON_4XX = os.getenv("FAILOVER_ON_4XX", "true").strip().lower() not in ("false", "0", "no")
WEBHOOK_PATH = "/api/webhook/realtime"
TIME_RESERVE = 0.3   # seconds kept back before the Lambda deadline, to log and raise

_health_cache = {}   # target name -> (expires_at, ok, detail)
_connecting = {}     # host:port -> worker still resolving or connecting after its time was up
_secret_cache = {}   # secret arn -> value
_secret_lookups = {} # secret arn -> lookup still running after its time was up


class ConfigError(Exception):
    pass


class SendError(Exception):
    """Send failed in a way that justifies trying another target."""


class OutOfTime(SendError):
    """The Lambda deadline is too close to start another request."""


class ClientError(Exception):
    """4xx from MDSS: the target answered but refused the event (configuration or state)."""


class Budget:
    """Caps request timeouts so every remaining step fits before the Lambda deadline."""

    def __init__(self, context, targets):
        remaining = None
        if context is not None and hasattr(context, "get_remaining_time_in_millis"):
            remaining = context.get_remaining_time_in_millis() / 1000.0
        self.deadline = None if remaining is None else time.monotonic() + remaining - TIME_RESERVE
        # A key kept in Secrets Manager is read once per warm container, within SEND_TIMEOUT.
        lookups = sum(1 for t in targets
                      if not t.get("api_key") and t.get("api_key_secret_arn") not in _secret_cache)
        need = len(targets) * (HEALTH_TIMEOUT + SEND_TIMEOUT) + lookups * SEND_TIMEOUT
        if remaining is not None and remaining < need:
            log.warning("Lambda has %.1f s left but trying %d target(s) can take %.0f s "
                        "(HEALTH_TIMEOUT + SEND_TIMEOUT each, plus SEND_TIMEOUT for each of "
                        "%d API key(s) still to read from Secrets Manager): timeouts are "
                        "shortened to fit. Raise the function timeout (60 s is a safe value).",
                        remaining, len(targets), need, lookups)

    def timeout(self, configured, steps_left):
        """Timeout for the next request when `steps_left` requests may still be needed.
        Raises SendError once the time is used up, so no request starts past the deadline."""
        if self.deadline is None:
            return configured
        left = self.deadline - time.monotonic()
        if left <= 0:
            raise OutOfTime("no time left before the Lambda timeout")
        return min(configured, left / max(1, steps_left))


def run_within(timeout, key, fn, *args):
    """Run fn(*args) and stop waiting after `timeout` seconds in total. Used for the
    Secrets Manager lookup only, whose own botocore timeouts end the worker soon after.

    A worker that is still running when the time is up cannot be stopped. It is kept under
    `key`, and no second one is started for that key while it is alive, so a warm container
    never collects them."""
    late = _secret_lookups.get(key)
    if late is not None and late.is_alive():
        raise TimeoutError("an earlier lookup of this secret is still running")
    _secret_lookups.pop(key, None)
    box = {}

    def work():
        try:
            box["value"] = fn(*args)
        except BaseException as e:  # handed back to the caller below
            box["error"] = e

    worker = threading.Thread(target=work, daemon=True)
    worker.start()
    worker.join(timeout)
    if worker.is_alive():
        _secret_lookups[key] = worker
        raise TimeoutError(f"no answer within {timeout:.1f} s")
    if "error" in box:
        raise box["error"]
    return box["value"]


def http_call(method, url, timeout, data=None, headers=None):
    """One HTTP request with a limit on its total time: returns (status, body).

    A socket timeout only limits each blocking read, so a peer that keeps trickling bytes
    would never hit it. The request therefore runs in a worker and, when the time is up,
    its connection is closed: the worker ends at once and nothing outlives the call.
    A status that was already received is kept even if the body did not arrive in time
    (the body is only diagnostic). Redirects are not followed.
    """
    u = urlsplit(url)
    # Name resolution cannot be interrupted, so a worker stuck there outlives its call. At
    # most one such worker is kept per host: while it is alive the host counts as not
    # answering, which also keeps a warm container from collecting stuck workers.
    stuck = _connecting.get(u.netloc)
    if stuck is not None and stuck.is_alive():
        raise TimeoutError("an earlier request to this host is still connecting")
    _connecting.pop(u.netloc, None)
    cls = http.client.HTTPSConnection if u.scheme == "https" else http.client.HTTPConnection
    conn = cls(u.hostname, u.port, timeout=timeout)
    box = {}
    cancelled = threading.Event()

    def work():
        try:
            conn.connect()               # DNS + connect: ends by the socket timeout at the latest
            box["sock"] = conn.sock      # kept here: http.client drops its own reference early
            if cancelled.is_set():       # the caller gave up meanwhile: send nothing
                conn.close()
                return
            conn.request(method, (u.path or "/") + (f"?{u.query}" if u.query else ""),
                         body=data, headers=headers or {})
            resp = conn.getresponse()
            box["status"] = resp.status
            box["body"] = resp.read(65536)
        except BaseException as e:  # handed back to the caller below
            box["error"] = e

    worker = threading.Thread(target=work, daemon=True)
    worker.start()
    worker.join(timeout)
    timed_out = worker.is_alive()
    if timed_out:
        cancelled.set()  # a worker still resolving or connecting stops before it sends
        if box.get("sock") is not None:
            try:  # wakes a worker blocked in recv
                box["sock"].shutdown(socket.SHUT_RDWR)
            except OSError:
                pass
            worker.join(1)
            conn.close()
        else:
            _connecting[u.netloc] = worker
    else:
        conn.close()
    if "status" in box:
        return box["status"], box.get("body", b"").decode("utf-8", "replace")
    if timed_out:
        raise TimeoutError(f"no answer within {timeout:.1f} s")
    raise box["error"]


# ----------------------------------------------------------------- configuration
def load_targets():
    raw = os.getenv("MDSS_TARGETS", "")
    try:
        targets = json.loads(raw)
    except ValueError as e:
        raise ConfigError(f"MDSS_TARGETS is not valid JSON: {e}")
    if not isinstance(targets, list) or not targets:
        raise ConfigError("MDSS_TARGETS must be a non-empty JSON list")
    for i, t in enumerate(targets):
        t.setdefault("name", f"target{i}")
        for k in ("base_url", "storage_client_id"):
            if not t.get(k):
                raise ConfigError(f"target {t['name']}: missing {k}")
        if not (t.get("api_key") or t.get("api_key_secret_arn")):
            raise ConfigError(f"target {t['name']}: need api_key or api_key_secret_arn")
        t["base_url"] = t["base_url"].rstrip("/")
    names = [t["name"] for t in targets]
    if len(set(names)) != len(names):  # name is the health-cache key
        raise ConfigError(f"target names must be unique: {names}")
    return targets


def cache_secret(arn, timeout):
    """Read the secret into the cache. A lookup that ends after its caller stopped waiting
    still fills the cache, so the next event finds the key."""
    _secret_cache[arn] = fetch_secret(arn, timeout)


def fetch_secret(arn, timeout):
    import boto3  # bundled in the Lambda Python runtime
    from botocore.config import Config
    # The endpoint region is not taken from SecretId: use the ARN's own region.
    region = arn.split(":")[3] if arn.count(":") >= 5 else None
    cfg = Config(connect_timeout=timeout, read_timeout=timeout, retries={"total_max_attempts": 1})
    return boto3.client("secretsmanager", region_name=region, config=cfg).get_secret_value(
        SecretId=arn)["SecretString"].strip()


def api_key(target, timeout=SEND_TIMEOUT):
    """The target's API key. A secret is read once per warm container, within `timeout`."""
    if target.get("api_key"):
        return target["api_key"]
    arn = target["api_key_secret_arn"]
    if arn not in _secret_cache:
        try:
            run_within(timeout, arn, cache_secret, arn, timeout)
        except Exception as e:  # unreachable Secrets Manager, denied, missing: try the next target
            raise SendError(f"cannot read API key secret: {type(e).__name__}: {e}")
    return _secret_cache[arn]


# ----------------------------------------------------------------- availability checks
def check_http_health(target, timeout=HEALTH_TIMEOUT):
    """GET <base_url>/api/health must answer 200 within the timeout."""
    try:
        status, _ = http_call("GET", target["base_url"] + HEALTH_PATH, timeout)
        return status == 200, f"HTTP {status}"
    except Exception as e:  # DNS, refused, timeout, TLS ...
        return False, f"{type(e).__name__}: {e}"

# Add more checks here, each takes (target, timeout) and returns (ok, detail).
CHECKS = [check_http_health]


def is_healthy(target, timeout=HEALTH_TIMEOUT):
    now = time.monotonic()
    hit = _health_cache.get(target["name"])
    if hit and hit[0] > now:
        return hit[1]
    ok, detail = True, "ok"
    for check in CHECKS:
        ok, detail = check(target, timeout / len(CHECKS))
        if not ok:
            detail = f"{check.__name__}: {detail}"
            break
    _health_cache[target["name"]] = (now + HEALTH_CACHE_TTL, ok)
    if not ok:
        log.warning("target %s unhealthy (%s)", target["name"], detail)
    return ok


def mark_down(target):
    """A send failure overrides the cached health so the next record skips this target."""
    _health_cache[target["name"]] = (time.monotonic() + HEALTH_CACHE_TTL, False)


def order_targets(targets):
    """Order in which targets are tried. Replace for weighted / per-bucket routing.
    Health is checked lazily in forward(), only for a target that is about to be used."""
    return list(targets)


# ----------------------------------------------------------------- sending
def send(target, record, timeout=SEND_TIMEOUT, key=None):
    payload = {"metadata": json.dumps(record),
               "storageClientId": target["storage_client_id"]}
    if target.get("scan_id"):
        payload["scanId"] = target["scan_id"]
    headers = {"ApiKey": key or api_key(target, timeout), "Content-Type": "application/json"}
    try:
        status, body = http_call("POST", target["base_url"] + WEBHOOK_PATH, timeout,
                                 json.dumps(payload).encode("utf-8"), headers)
    except Exception as e:
        raise SendError(f"{type(e).__name__}: {e}")
    if 400 <= status < 500:  # the status decides, also when its body came too late
        raise ClientError(f"HTTP {status} {body}")
    if not 200 <= status < 300:  # 5xx, a redirect, or an interim 1xx: not an acceptance
        raise SendError(f"HTTP {status} {body}")
    return body


def forward(record, targets, budget=None):
    budget = budget or Budget(None, targets)
    candidates = order_targets(targets)
    key = record["s3"]["object"]["key"]
    errors, rejected = [], None
    for i, t in enumerate(candidates):
        after = 3 * (len(candidates) - i - 1)   # health + API key + send for each later target
        try:
            if not is_healthy(t, budget.timeout(HEALTH_TIMEOUT, after + 3)):
                errors.append(f"{t['name']}: unhealthy")
                continue
            # The key first (a Secrets Manager call on a cold start), then the send gets
            # a timeout worked out from the time that is really left.
            secret = api_key(t, budget.timeout(SEND_TIMEOUT, after + 2))
            resp = send(t, record, budget.timeout(SEND_TIMEOUT, after + 1), secret)
            log.info("key=%s sent to %s%s %s", key, t["name"],
                     "" if t is targets[0] else " (FAILOVER)", resp)
            return t["name"]
        except OutOfTime as e:  # not the target's fault: do not mark it down
            errors.append(f"{t['name']}: {e}")
            break
        except SendError as e:
            log.error("send to %s failed: %s", t["name"], e)
            mark_down(t)
            errors.append(f"{t['name']}: {e}")
        except ClientError as e:
            # The target is up but refuses the event. Not cached as down: it costs one fast
            # request per event and the target is used again as soon as it accepts.
            log.error("target %s rejected key=%s: %s. Check its Real-Time scan, licence, "
                      "storage client ID and API key.", t["name"], key, e)
            errors.append(f"{t['name']}: {e}")
            rejected = rejected or e
            if not FAILOVER_ON_4XX:
                raise
    if rejected and len(errors) == 1:
        raise rejected
    raise SendError("no target accepted the event: " + "; ".join(errors))


# ----------------------------------------------------------------- entry point
def lambda_handler(event, context):
    targets = load_targets()
    budget = Budget(context, targets)
    failed = []
    for record in event.get("Records", []):
        record["s3"]["object"]["key"] = unquote_plus(record["s3"]["object"]["key"])
        try:
            forward(record, targets, budget)
        except (SendError, ClientError) as e:
            log.error("record failed: %s", e)
            failed.append(str(e))
    if failed:
        raise RuntimeError(f"{len(failed)} record(s) failed: {failed[0]}")
    return {"processed": len(event.get("Records", []))}
