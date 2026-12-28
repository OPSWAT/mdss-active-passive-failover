# MDSS event-based real-time processing for on-premises S3 storage

A small relay that receives the S3 event notifications an on-premises object storage sends for new objects, and passes each one to MDSS Event-Based real-time processing. It works with any storage that can send the standard S3 notification (a JSON body with a `Records` list) to a webhook, for example Dell ObjectScale 4.1 and later, NetApp StorageGRID 12.0 and later, and MinIO.

You give the relay only the MDSS address and an API key. It reads from MDSS which storage units run Event-Based real-time processing and sends every new object to the unit that watches its bucket and folder, with the same request as the MDSS AWS Lambda example. It is a sample you can adapt, like the other scripts in this repository.

```
Storage bucket ──S3 event notification──▶ s3_event_relay.py ──POST /api/webhook/realtime (ApiKey header)──▶ MDSS
                                                │
                                                └── every 30 s: which units run Event-Based (GET /api/account)
```

## Files

| File | Purpose |
|---|---|
| `s3_event_relay.py` | The relay: Python 3.9+, standard library only, Windows or Linux |
| `config.example.ini` | Settings template, laid out like the `config.ini` of the OPSWAT SMB and ONTAP connectors: copy it to `config.ini` |

## Requirements

- MDSS 4.6.0 or later. Older versions do not say which units run Event-Based, so the relay would find none.
- Python 3.9 or later on a machine the storage can reach and that can reach MDSS. The MDSS server itself is fine.
- The storage sends S3 event notifications to an HTTP endpoint (a webhook).

## Setup

### 1. In MDSS

1. Add each bucket, or folder of a bucket, as a storage unit (an S3 Compatible account).
2. Start **Event-Based Real-Time Processing** on each of those units.
3. Create an **API key** (Profile information, Configure API key, Generate, Save). The key's user needs **Workflows Read** (to send events), **Accounts Read** (to list the accounts) and **View** on the storage units (Storages, all of them or each watched one): MDSS leaves out of the account list every unit the user cannot view, and the relay then finds no unit. A dedicated user with a role that holds only these three is the safest choice.

### 2. The relay

1. Copy the `s3-event-relay` folder to the machine, for example to `C:\mdss-s3-event-relay` or `/opt/mdss-s3-event-relay`.
2. Copy `config.example.ini` to `config.ini` in the same folder, and set `IP`, `Port` and `Apikey` under `[MetaDefender Storage Security]`. For Dell ObjectScale, also set `DecodeObjectKeys=0` under `[Settings]` (see [The storage](#3-the-storage)).
3. Run it:

   ```
   python s3_event_relay.py
   ```

   On Windows, `py -3 s3_event_relay.py` also works. The log, on the console and in `logs\relay-<date>.log`, should show `watching N unit(s): ...`, one entry per unit with Event-Based running.
4. Let only the storage nodes reach the relay's port (8080 by default). On Windows:

   ```powershell
   New-NetFirewallRule -DisplayName "MDSS S3 event relay" -Direction Inbound -Protocol TCP -LocalPort 8080 -RemoteAddress 192.0.2.11,192.0.2.12 -Action Allow
   ```

   with your storage nodes' addresses.
5. To keep it running after a reboot, see [Running as a service](#running-as-a-service).

### 3. The storage

Send only **object-created** events (`s3:ObjectCreated:*`) to `http://<relay-host>:8080/`. The relay ignores other events, and the tag, retention and legal-hold changes some storages report as object-created (MinIO's `s3:ObjectCreated:PutTagging` and others).

**Dell ObjectScale 4.1 and later**

ObjectScale sends notifications only when every node has at least 128 GB of memory (Dell's KB 000443989 says to upgrade nodes to 192 GB for it) and each site has a single storage pool. Otherwise **Notification Target** is missing under **Manage**. Only objects written through the S3 API to buckets without file system access are reported, not those written over NFS, Swift, Atmos or CAS.

1. In the relay's `config.ini`, set `DecodeObjectKeys=0` under `[Settings]`, and restart the relay if it is running. ObjectScale sends object names as they are, not URL-encoded as AWS does. With the default `DecodeObjectKeys=1`, a name with `+` in it (and some names with `%`) is changed before it reaches MDSS, and that object is not scanned: the relay logs it as forwarded, and MDSS logs only that a file with the changed name was not found in storage.
2. Create a notification target: **Manage**, **Notification Target**, **NEW WEBHOOK**.
   - **Name**: lowercase letters and digits only, for example `mdssrelay`.
   - **Endpoint**: the full URL, `http://<relay-host>:8080/`.
   - **Namespace**: the namespace of the buckets. It cannot be changed later, and a target serves only the buckets of its own namespace, so create one target per namespace.
   - **Authentication Token**: any value. ObjectScale sends it as it is, with no `Bearer` prefix, in the `Authorization` header; the relay does not check it.
   - **CA Certificate**: leave it empty; the relay listens on plain HTTP.
   - **Pre Backoff Retries** and **Backoff Retries**: set both above 0, for example 10 and 11. Both default to 0, and then ObjectScale does not resend a notification the relay answers with 503, so an event that arrives while MDSS is unavailable is lost. Pre-backoff retries come at least 60 seconds apart; backoff retries start at 60 seconds and roughly double up to 24 hours. 10 and 11 keep resending for about two days; the maximum, 10 and 23, for about 14 days.
3. Start the relay before you add event rules: ObjectScale checks the target when a rule is saved.
4. On each bucket, add an event rule: the bucket's **S3 Notification Event Notification Rules** tab (for an existing bucket, edit the bucket), **NEW EVENT RULE**, the events **s3:ObjectCreated:\***, and the target `urn:osc:webhook::<namespace>:<name>`. If the MDSS unit watches a folder, put that folder (for example `reports/`) in **Prefix**, so only its objects are sent.

To set the rule on many buckets with a script, use the S3 call `PutBucketNotificationConfiguration`, or `PUT /object/bucket/<bucket>/notification?namespace=<namespace>` on the management API (port 4443):

```xml
<NotificationConfiguration>
  <TopicConfiguration>
    <Id>mdss</Id>
    <Topic>urn:osc:webhook::NAMESPACE:mdssrelay</Topic>
    <Event>s3:ObjectCreated:*</Event>
  </TopicConfiguration>
</NotificationConfiguration>
```

Both calls **replace** the bucket's whole notification configuration: read the current one first and add this rule to it, or the bucket's other rules are deleted. Both also check the target, unless the request carries the header `x-amz-skip-destination-validation: true`.

The Dell steps follow the ObjectScale 4.2 Administration Guide and Data Access Guide.

**NetApp StorageGRID 12.0 and later**

Not tested on a StorageGRID yet. NetApp's documentation shows only `https://` addresses for webhook endpoints, and the relay listens on plain HTTP. If **Test and create endpoint** refuses the `http://` address, put a reverse proxy with HTTPS in front of the relay.

1. In the Tenant Manager, create a platform services endpoint of type **Webhook**, with the URI `http://<relay-host>:8080/` and the URN `urn:mysite:webhook:optional:optional:mdss-relay`, then select **Test and create endpoint**.
2. On each bucket, open Platform services, Event notifications, select **Enable event notifications**, and paste:

   ```xml
   <NotificationConfiguration>
     <TopicConfiguration>
       <Id>mdss</Id>
       <Topic>urn:mysite:webhook:optional:optional:mdss-relay</Topic>
       <Event>s3:ObjectCreated:*</Event>
     </TopicConfiguration>
   </NotificationConfiguration>
   ```

StorageGRID 11.x has no webhook endpoint type and cannot be used.

**MinIO** (useful for a test)

```
mc admin config set ALIAS notify_webhook:relay endpoint="http://<relay-host>:8080/" queue_dir="/data/relay-queue"
mc admin service restart ALIAS
mc event add ALIAS/BUCKET arn:minio:sqs::relay:webhook --event put
```

The `queue_dir` makes MinIO keep events and send them again while the relay or MDSS is unavailable. `--event put` also sends tag changes (`s3:ObjectCreated:PutTagging`); the relay ignores them, so a workflow that tags the files it scans does not have them scanned again.

## Configuration

Settings are read from `config.ini` next to the script; `--config PATH` reads another file. The layout is the one of the OPSWAT SMB and ONTAP connectors. Section and key names are not case-sensitive. A missing or unusable required value stops the relay; an unusable optional value falls back to its default and the log says so. An environment variable named `S3_RELAY_<KEY>` overrides a key, for example `S3_RELAY_APIKEY`; a relay with no `config.ini` reads these variables only.

| Section | Key | Required | Default | Meaning |
|---|---|---|---|---|
| MetaDefender Storage Security | `IP` | yes | | MDSS address: IP or host name, with no scheme, port or path |
| | `Port` | yes | | MDSS HTTP port |
| | `PortSsl` | no | 443 | MDSS HTTPS port |
| | `IgnoreCertErrors` | no | 0 | 1 accepts an MDSS certificate this machine does not trust (for example a self-signed one) |
| | `Apikey` | yes | | MDSS API key, sent in the `ApiKey` header |
| Settings | `ListenHost` | no | 0.0.0.0 | Address the relay listens on |
| | `ListenPort` | no | 8080 | Port the storage sends to |
| | `StorageSyncIntervalInSeconds` | no | 30 | How often the units are read from MDSS. A unit gets events once a read has found it: up to this long after Event-Based is started |
| | `RequestTimeoutInSeconds` | no | 10 | Time each MDSS call may take |
| | `DecodeObjectKeys` | no | 1 | 1 URL-decodes object names, as the AWS notification format encodes them (`Q4+report.pdf` is `Q4 report.pdf`). 0 for a storage that sends names unencoded: set 0 for Dell ObjectScale. With the wrong value some objects are not scanned (see [Troubleshooting](#troubleshooting)) |
| | `AccountIds` | no | | MDSS account IDs, `;`-separated: only their units are used. Needed only when two S3 storages have buckets with the same name |
| | `LogPath` | no | `logs` next to the script | Log folder; a relative path is taken from the script's folder |
| | `LogLevel` | no | Information | Verbose, Debug, Information, Warning, Error or Fatal. Debug and Verbose also log every request the storage sends, headers and body |
| | `LogRetentionCountInFiles` | no | 7 | Log files kept, from 1 to 200 |
| | `LogMaxFileSizeInMegabytes` | no | 100 | Size at which a log file rolls over, from 1 to 1024 |

**HTTP or HTTPS.** The relay first asks MDSS for `/api/health` on `Port`, a call that carries no API key. If MDSS answers with a redirect to HTTPS on the same host, or the HTTP port fails at the connection level (or, on this first check, does not answer at all, as when a firewall drops its traffic), the relay moves to HTTPS on `PortSsl` once `/api/health` answers successfully there, and never goes back to HTTP. Any other answer on `PortSsl` (for example from a reverse proxy or a Kubernetes ingress on 443 while MDSS is down) does not count, so the relay cannot move to the wrong server. The move is saved as `state\mdss-https` next to the script, so after a restart the relay starts on HTTPS; delete that file to let it try HTTP again. A certificate failure is never retried over HTTP, and a redirect to another host is not followed: the log says to set `IP` to that host.

## Logs

- The log is written to `relay-<yyyyMMdd>.log` in `LogPath` (by default `logs` next to the script). A new file starts every day and when the current one reaches `LogMaxFileSizeInMegabytes` (`relay-<yyyyMMdd>_001.log` and so on). The newest `LogRetentionCountInFiles` files are kept.
- A warning or error identical to one already in the current file is not written again until the file rolls. So a failure repeated on every resend, during an MDSS outage for example, cannot push out the lines that explain it; every file still carries it once.
- The console shows the log too when the relay runs in a terminal. Started as a task or a service, it writes to the files only.
- A `LogPath` that cannot be used falls back to the default folder, and the log says why.
- A relay that cannot start, for example because `config.ini` is missing a value, writes why to the default `logs` folder before it exits.
- The first lines after a start list the effective settings, without the API key.

## Behaviour

- **Events**: object-created events are forwarded: `ObjectCreated:Put`, `Post`, `Copy` and `CompleteMultipartUpload`, with or without the `s3:` prefix. Other events are answered and ignored: deletes, delete markers and restores, and the tag, retention and legal-hold changes MinIO reports as `s3:ObjectCreated:PutTagging`, `PutRetention`, `PutLegalHold` and `DeleteTagging` (forwarded, a tag change would have the object scanned again, without end when the workflow tags the files it scans).
- **Routing**: an event goes to every unit whose bucket is the event's bucket and whose folder contains the object, by the same rule MDSS uses. A unit for the whole bucket takes every object in it.
- **Unit list**: read when the relay starts and every `StorageSyncIntervalInSeconds`. An event no unit in the last list watches is answered 200 and not forwarded, so a unit started or recreated a moment ago gets events once the next read has found it, up to `StorageSyncIntervalInSeconds` (30 seconds by default) after Event-Based is started. When MDSS answers 404 because the unit's Event-Based scan was stopped, the event is dropped the same way. Any other 404 is answered 503, because MDSS also sends it when a lookup inside MDSS fails. If the unit was deleted, the resent event is answered 200 once the next read has dropped the unit from the list. If a read fails, the previous list stays.
- **Health check**: `GET` or `HEAD` on any path answers 200.

What the relay answers the storage:

| Answer | When | What the storage does |
|---|---|---|
| 200 | Forwarded; a test request; nothing to forward; no unit watches that bucket or folder; the unit's Event-Based scan was stopped; MDSS refused the event for a reason a resend cannot fix | Nothing more |
| 400 | The body is not an S3 notification, or is larger than 10 MB | Stops trying |
| 503 | MDSS could not take an event now (unavailable, timeout, error 5xx, API key refused, no valid licence, a 404 that does not say the scan was stopped), or the unit list has not loaded since the relay started | Sends the notification again later (Dell ObjectScale only if the target's retries are above 0) |

Calls to MDSS are made before the relay answers, and nothing is stored on the relay's disk, so a 503 makes the storage resend everything in that notification.

## Running as a service

### Windows

**Task Scheduler** (built in). In PowerShell as administrator, with the path of your Python (`py -3 -c "import sys; print(sys.executable)"` prints it) and of the folder:

```powershell
$dir    = "C:\mdss-s3-event-relay"
$python = "C:\Program Files\Python312\python.exe"
$action    = New-ScheduledTaskAction -Execute $python -Argument "`"$dir\s3_event_relay.py`"" -WorkingDirectory $dir
$trigger   = New-ScheduledTaskTrigger -AtStartup
$settings  = New-ScheduledTaskSettingsSet -ExecutionTimeLimit ([TimeSpan]::Zero) -RestartCount 999 -RestartInterval (New-TimeSpan -Minutes 1)
$principal = New-ScheduledTaskPrincipal -UserId "SYSTEM" -LogonType ServiceAccount -RunLevel Highest
Register-ScheduledTask -TaskName "MDSS S3 event relay" -InputObject (New-ScheduledTask -Action $action -Trigger $trigger -Settings $settings -Principal $principal)
Start-ScheduledTask -TaskName "MDSS S3 event relay"
```

- The log is in the `logs` folder next to the script (see [Logs](#logs)): a scheduled task has no console.
- `-ExecutionTimeLimit ([TimeSpan]::Zero)` removes the default limit that would stop the task after three days. `-RestartCount` and `-RestartInterval` start it again if it exits.
- Install Python for all users, so the SYSTEM account can run it.
- To stop it: `Stop-ScheduledTask -TaskName "MDSS S3 event relay"`. To remove it: `Unregister-ScheduledTask -TaskName "MDSS S3 event relay" -Confirm:$false`.

**NSSM**, if you prefer a Windows service and have [NSSM](https://nssm.cc/) installed:

```
nssm install "MDSS S3 event relay" "C:\Program Files\Python312\python.exe" "C:\mdss-s3-event-relay\s3_event_relay.py"
nssm set "MDSS S3 event relay" AppDirectory "C:\mdss-s3-event-relay"
nssm start "MDSS S3 event relay"
```

### Linux (systemd)

Create the user the service runs as, and give it the folder:

```bash
sudo useradd --system --no-create-home --shell /usr/sbin/nologin mdss-relay
sudo chown -R mdss-relay /opt/mdss-s3-event-relay
```

Create `/etc/systemd/system/mdss-s3-event-relay.service`:

```ini
[Unit]
Description=MDSS S3 event relay
After=network-online.target
Wants=network-online.target

[Service]
Type=simple
User=mdss-relay
WorkingDirectory=/opt/mdss-s3-event-relay
ExecStart=/usr/bin/python3 /opt/mdss-s3-event-relay/s3_event_relay.py
Restart=always
RestartSec=10

[Install]
WantedBy=multi-user.target
```

Then:

```bash
sudo systemctl daemon-reload
sudo systemctl enable --now mdss-s3-event-relay
tail -f /opt/mdss-s3-event-relay/logs/relay-$(date +%Y%m%d).log
```

The log is in the `logs` folder (or `LogPath`), not in the journal: a service has no terminal. The `mdss-relay` user needs write access to that folder and to `state`.

## Security

- The relay does not authenticate the requests it receives: the storages do not send MDSS's API key. Keep its port on the internal network and open it only to the storage nodes.
- What someone who can reach the port could do: make MDSS scan objects that already exist in a bucket or folder MDSS watches (MDSS reads them from the storage with its own credentials), and add load with repeated requests. A connection that sends nothing for 2 minutes is closed, so idle or stalled connections do not pile up.
- Turn HTTPS on in MDSS and keep `IgnoreCertErrors=0`: the relay then sends the key over HTTPS only. If MDSS serves only HTTP, the key travels unencrypted.
- Protect the API key: keep `config.ini` readable only by the account that runs the relay. On Windows, for the Task Scheduler setup above (the relay runs as SYSTEM): `icacls config.ini /inheritance:r /grant:r SYSTEM:R Administrators:F`; afterwards edit the file from an elevated editor. On Linux: `chown mdss-relay config.ini && chmod 600 config.ini`. The relay never writes the key to its log.
- With `LogLevel=Debug` the log contains every request the storage sends, including any token it adds (Dell ObjectScale sends the target's authentication token in the `Authorization` header).

## Limitations

- **A remediation must not write into a watched bucket or folder.** If a workflow's Move, Copy or sanitized-copy destination is inside a bucket or folder that a unit with Event-Based watches, MDSS's own copy is a new object: the storage reports it, the relay forwards it, MDSS scans it and copies it again, every few seconds, without end. Put remediation destinations outside every watched scope. The same happens with the AWS Lambda example.
- MDSS does not allow two units with Event-Based on overlapping locations, so units on one bucket must watch separate folders.
- Event-Based scans with a partition are not supported: the relay's calls reach only the unit's scan without a partition.
- Events the storage gives up on are lost: the relay keeps nothing on disk and there is no catch-up scan. Each storage resends for a while (Dell ObjectScale as often as the target's retries allow, none by default; StorageGRID until the endpoint answers). A storage also keeps only so many unsent notifications: during a burst larger than that, it drops the rest before they reach the relay (MinIO logs `the maximum store limit reached`), so size that limit for your largest burst.
- Dell ObjectScale disables a target that keeps failing beyond its retries: its status becomes `DISABLED_RETRY_INTERVAL_EXCEEDED`, and from then on it sends and keeps nothing. After a long MDSS or relay outage, check the target's status under **Manage**, **Notification Target**.
- When the storage resends after a 503, objects of that notification already forwarded are scanned again. Dell ObjectScale delivers each notification at least once, so an object can also be scanned twice now and then.
- While MDSS is unavailable for a long time, StorageGRID's queue of unsent notifications grows and can slow down or fail uploads.
- The relay's own port has no HTTPS and no client certificates (StorageGRID's only webhook authentication is client certificates).
- Each read of the unit list downloads every S3 account with its units. With thousands of units, raise `StorageSyncIntervalInSeconds`; a new unit then waits longer for its first events.
- MDSS Cloud (multi-tenant) is not supported.

## Troubleshooting

| Log line | Meaning |
|---|---|
| `configuration error, the relay cannot start: ...` | Fix the value it names in `config.ini`. `no config file at ...` means the relay found no `config.ini` there |
| `cannot read the unit list from MDSS (the API key is invalid, expired or revoked)` | Fix `Apikey`; the relay answers 503 meanwhile, so nothing is lost while the storage keeps resending |
| `cannot read the unit list from MDSS (the API key's user lacks Accounts Read)` | Give the key's user the Accounts Read permission |
| `no S3 unit runs Event-Based real-time processing` | Start Event-Based on the units; or the key's user lacks View on the storage units (the line then adds `MDSS lists N S3 account(s) but no storage unit`); or MDSS is older than 4.6.0 |
| `no watched unit for s3://bucket/path/name, not forwarded` right after Event-Based was started | The relay has not read the units since; it finds the unit within `StorageSyncIntervalInSeconds` |
| `no watched unit for s3://bucket/path/name, not forwarded` | No unit with Event-Based watches that bucket and folder, or the bucket name differs from the unit's |
| Some objects whose names have spaces, punctuation or non-Latin letters are not scanned while the others are | `DecodeObjectKeys` does not match your storage. Set `LogLevel=Debug`, upload such a file and look at `s3.object.key` in the logged request: `%XX` codes, or `+` where the name has a space, need `1`; the name exactly as it is needs `0` |
| `MDSS could not take ... answered 503 so the storage resends` | MDSS is unavailable or slow; the storage sends the event again later |
| `request that is not JSON answered 400` | The storage sends another format; set `LogLevel=Debug` to see what arrives |
| `... switched to HTTPS on port 443, for good` | MDSS answers on HTTPS; nothing to do |
| `MDSS redirects ... another host than IP: set IP to that host` | Set `IP` to the host name MDSS redirects to |
| Nothing at all when a file is uploaded | The storage cannot reach the relay (firewall, address, port), the bucket has no event rule, or (Dell ObjectScale) the target is disabled |

On Dell ObjectScale:

| Sign | Meaning |
|---|---|
| **Notification Target** missing under **Manage**, or alert `S3_NOTIFICATION_FEATURE_DISABLED` (1805) | Notifications are off: a node has too little memory, or a site has more than one storage pool |
| Saving an event rule fails | ObjectScale could not reach the relay, or the relay refused its check: start the relay first, then look at its log |
| Alert `EVENT_DESTINATION_DELIVERY_MISCONFIGURED` (1804) | A notification could not be delivered; the alert shows the endpoint, the HTTP status and the reason. 400 means the relay refused the body (its log says why); 503 means MDSS could not take the event; any other failure usually means ObjectScale cannot reach the relay. More detail is in `nds.log` on the ObjectScale nodes |
| Alert `EVENT_DESTINATION_DELIVERY_UNSTABLE` (1806) | Fewer than 80% of deliveries to the target succeeded in 15 minutes; look for 503 answers in the relay's log |
| Target status `DISABLED_RETRY_INTERVAL_EXCEEDED` | The target failed beyond its retries and is disabled (see [Limitations](#limitations)) |

## Extending

- **Routing**: change `UnitCatalog.match` (for example to route by the storage's address or by a tag).
- **Event types**: change `is_wanted_event`.
- **Checking incoming requests**: add a check of a header or the client's address at the start of `RelayHandler.do_POST`, for example of the `Authorization` header in which Dell ObjectScale sends the target's authentication token, as it is, with no `Bearer` prefix.
