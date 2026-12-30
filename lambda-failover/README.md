# MDSS event-based RTP Lambda with failover

AWS Lambda template that forwards S3 events to an MDSS instance and fails over to another
instance when the first one is unavailable. Use it for multi-region active/active
deployments: each region's bucket triggers the Lambda in its own region, which prefers the
local MDSS and falls back to the remote one.

Nothing is synchronised between the MDSS instances. Each target carries its own
`storageClientId` and API key, because both differ per instance.

```
S3 bucket ──event──▶ Lambda ──health check──▶ target 1 (local MDSS)   ── healthy ─▶ POST /api/webhook/realtime
                                  │
                                  └── unhealthy / send failure ──▶ target 2 (remote MDSS) ─▶ POST /api/webhook/realtime
```

## Files

| File | Purpose |
|---|---|
| `lambda_function.py` | Lambda handler, Python 3.9+, standard library only (`boto3` is used only for Secrets Manager) |

## Setup

Follow the standard MDSS guide for the IAM role, the Lambda function and the S3 trigger
("AWS Lambda with S3 Trigger for MDSS Real-Time Processing" in the MDSS docs), then
replace the function code with `lambda_function.py` and set the environment variables below.

On **every** MDSS instance (primary and failover):

1. Add the bucket as a storage unit and note its **storage client ID** (it differs per instance).
2. Create an **API key** (Profile information, Configure API key, Generate, Save).
3. Start an **Event-Based Real-Time Processing** scan on that storage unit.

## Configuration

| Variable | Default | Description |
|---|---|---|
| `MDSS_TARGETS` | required | JSON list of targets, in order of preference (first = primary) |
| `HEALTH_PATH` | `/api/health` | Path of the availability check (unauthenticated apigateway endpoint). For MDSS before 4.6.0 set it to `/api/version`, see [MDSS before 4.6.0](#mdss-before-460) |
| `HEALTH_TIMEOUT` | `3` | Health check timeout, seconds |
| `HEALTH_CACHE_TTL` | `15` | Seconds a health result is reused by a warm container |
| `SEND_TIMEOUT` | `10` | Webhook request timeout, seconds |
| `FAILOVER_ON_4XX` | `true` | Try the next target when one rejects the event with HTTP 4xx. `false` stops at the 4xx |
| `LOG_LEVEL` | `INFO` | Python log level |

Target fields:

| Field | Required | Description |
|---|---|---|
| `name` | no | Label used in logs and as the health-cache key, must be unique |
| `base_url` | yes | MDSS base URL without trailing `/`, e.g. `https://mdss-use1.example.com` |
| `storage_client_id` | yes | Storage client ID **on that instance** |
| `api_key` | one of | API key in plain text (prefer the secret ARN) |
| `api_key_secret_arn` | one of | Secrets Manager secret holding the key as a plain string; the execution role needs `secretsmanager:GetSecretValue` on it |
| `scan_id` | no | Only when the instance runs Event-Based scans with a **partition**: the scan ID that must accompany every request (differs per instance) |

Example for the Lambda in us-east-1 (swap the order for the us-east-2 Lambda):

```json
[
  {"name": "use1", "base_url": "https://mdss-use1.example.com",
   "storage_client_id": "0c5454e3-d576-44c5-8ce4-cdc078011d0b",
   "api_key_secret_arn": "arn:aws:secretsmanager:us-east-1:111111111111:secret:mdss-use1-key"},
  {"name": "use2", "base_url": "https://mdss-use2.example.com",
   "storage_client_id": "5d1f7a52-81c3-4d6e-9a42-2b0e6c3f9a10",
   "api_key_secret_arn": "arn:aws:secretsmanager:us-east-1:111111111111:secret:mdss-use2-key"}
]
```

Secrets are read from the region in the secret ARN. To keep the Lambda independent of the other region, replicate both secrets to the Lambda's own region (Secrets Manager multi-region replication) and use the local replica ARNs.

The Lambda must reach all targets over the network (VPC, routing, security groups), and
its timeout must exceed `HEALTH_TIMEOUT` + `SEND_TIMEOUT` per target (60 s is a safe value).
**The AWS default of 3 s is too short.** The function shortens its request timeouts to fit
the time it has and logs a warning, so it still fails over, but a slow healthy target can
then be skipped. With HTTPS, each target's certificate must be trusted by the Lambda
runtime (a public CA); otherwise the target is reported as unhealthy.

### MDSS before 4.6.0

MDSS before 4.6.0 asks for an API key on `/api/health` and answers 401 without one. The
availability check sends no key, so with the default path the Lambda takes a healthy instance
for a failed one, skips it and logs `target <name> unhealthy (HTTP 401)`. For these versions
set `HEALTH_PATH` to `/api/version`, which answers without a key.

`HEALTH_PATH` applies to every target. Use `/api/version` only while a target runs MDSS before
4.6.0, and go back to the default once all targets are on 4.6.0 or later: a later MDSS release
may ask for sign-in on `/api/version`.

## Behaviour

* **Availability check**: `GET <base_url>/api/health` must return 200. Results are cached per
  warm container for `HEALTH_CACHE_TTL`, and a failed send marks the target down immediately.
  The check only proves that the MDSS API gateway answers: it stays 200 while a backend
  service, the database, the cache or the queue is down. Those cases are caught by the send.
* **Order**: targets are tried in order, unhealthy ones are skipped. A target is checked only
  when it is about to be used. The primary is used again as soon as it works (automatic failback).
* **Failover triggers**: connection error, timeout, or HTTP 5xx on the webhook.
* **Failover on 4xx** (Real-Time Processing not enabled or scan stopped, licence not valid,
  unknown storage, invalid key): the target is up but cannot take the event, so the next
  target is tried. Every rejection is logged as an error naming the target, so a
  configuration problem stays visible. If every target rejects, the record fails. Set
  `FAILOVER_ON_4XX=false` to stop at the first 4xx instead.
* **Time budget**: health checks, the API key lookup in Secrets Manager and sends are capped
  in total time so that every target can be tried before the Lambda timeout, instead of the
  function being stopped with `Task timed out`. No request starts once the time is used up.
  A request that runs out of time is closed, and HTTP redirects are not followed: use the
  final URL (scheme and host) in `base_url`.
  A request still resolving the host name when its time is up cannot be interrupted; until
  it ends, that host counts as not answering.
* **API key secret**: if a target's secret cannot be read (no access, Secrets Manager
  unreachable), that target is skipped and the next one is tried.
* **Failed records**: the function processes all records, then raises if any failed, so Lambda's
  asynchronous retry (and a dead-letter queue or on-failure destination, if configured) re-delivers
  the event. Configure one for events that must not be lost.

## Troubleshooting

| Log line | Meaning |
|---|---|
| `sent to <name>` | Accepted by the primary |
| `sent to <name> (FAILOVER)` | Accepted by a later target |
| `target <name> unhealthy (...)` | The availability check failed: unreachable, refused, timeout, TLS, or not 200. `HTTP 401` from a running instance: MDSS before 4.6.0, set `HEALTH_PATH=/api/version` |
| `send to <name> failed: ...` | Timeout, connection error or 5xx on the webhook; the next target is tried |
| `target <name> rejected key=...: HTTP 4xx` | The instance answered but refused: check its Real-Time scan, licence, storage client ID and API key |
| `Lambda has N s left but trying ...` | The function timeout is too short: raise it |
| `Task timed out after N seconds` and no line above | Old template with a short function timeout: update the code and raise the timeout |

## Extending

* **More availability checks**: add `def check_xxx(target, timeout) -> (ok, detail)` to `CHECKS`.
  A target is healthy only if all checks pass (for example latency, version, a deeper probe).
* **Routing policy**: change `order_targets()` for weighted, per-bucket or latency-based order.
* **More targets**: append to `MDSS_TARGETS`, no code change.

## Limitations

* Scan results and history stay on the instance that scanned the file.
* If MDSS accepted a file but answered with a 5xx or too late, the failover instance scans
  it again (a duplicate scan, never a lost event).
* S3 events are regional: a full outage of the bucket's region also stops its Lambda.
* This covers event-based RTP only. For scheduled scans see `active-passive.py`.
