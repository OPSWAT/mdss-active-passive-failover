# Active-Passive Monitoring Script

This script monitors an active MDSS instance and starts Real-Time Processing on a passive instance when the active instance becomes unavailable. One running script protects any number of storage units.

## Overview

The script performs the following functions:
- Checks the active instance's health route (`GET /api/health`) once per interval. MDSS before 4.6.0 asks for an API key there and answers 401: the script then checks `GET /api/version`, which needs no key
- Tracks consecutive failures with a configurable threshold
- When the threshold is reached, starts Real-Time Processing (Polling) on the passive instance, one request per storage unit, each with its own workflow, scan name and priority
- Tries a unit whose start failed again at every check, without starting the others again
- Re-arms all units when the active instance recovers
- Checks the HTTPS certificate and host name of both instances, and never sends the API key to an instance whose certificate fails the check
- Checks the configuration at start: the settings, both certificates, and that every storage unit and workflow exists on the passive instance

## Prerequisites

### Python Requirements
- Python 3.7 or higher
- `requests` library

### Installation Steps

1. **Install Python dependencies:**
   ```bash
   pip install requests
   ```

2. **Make the script executable:**
   ```bash
   chmod +x active-passive.py
   ```

## Environment Variables

All configuration is done through environment variables with the `PASSIVE_MODE_` prefix.

### Instances and monitoring

| Variable | Description | Default | Required | How to Obtain |
|----------|-------------|---------|----------|---------------|
| `PASSIVE_MODE_ACTIVE_URL` | URL of the active instance (e.g., https://mdss-active.example.com) | None | Yes | Same as browser base URL without a trailing / |
| `PASSIVE_MODE_ACTIVE_PORT` | Port of the active instance | None | Yes | 80 by default, 443 when using https |
| `PASSIVE_MODE_PASSIVE_URL` | URL of the passive instance | None | Yes | Same as browser base URL without a trailing / |
| `PASSIVE_MODE_PASSIVE_PORT` | Port of the passive instance | None | Yes | 80 by default, 443 when using https |
| `PASSIVE_MODE_API_KEY` | API key of a user on the passive instance | None | Yes | Settings -> Users -> (username) -> Configure API Key. The user needs read access to workflows, write access to scans, and read and write access to each storage unit |
| `PASSIVE_MODE_CHECK_INTERVAL` | Health check interval in seconds | 60 | No | Set based on desired monitoring frequency |
| `PASSIVE_MODE_TIMEOUT` | Request timeout in seconds | 10 | No | Adjust based on network conditions |
| `PASSIVE_MODE_FAILURE_THRESHOLD` | Number of consecutive failures before the passive scans are started | 3 | No | Set based on desired sensitivity |
| `PASSIVE_MODE_CA_FILE` | File with the certificate(s) to trust for HTTPS, in PEM format | The public CA list that comes with `requests` | No | See [HTTPS certificates](#https-certificates) |
| `PASSIVE_MODE_TLS_VERIFY` | Set to `false` to skip the certificate check. For test setups only | true | No | See [HTTPS certificates](#https-certificates) |

### Storage units

Each storage unit has a number. Add the number to the setting name: `_1`, `_2`, `_3` and so on. The numbers do not have to be consecutive, and `_02` is the same unit as `_2`.

| Variable | Description | Default | Required | How to Obtain |
|----------|-------------|---------|----------|---------------|
| `PASSIVE_MODE_STORAGE_ID_<n>` | Storage unit ID of unit n **on the passive instance** | None | Yes, one per unit | From browser dashboard URL, e.g. http://hostname/dashboard/**0198eb49-3ed3-753b-a46a-260feee38bd3** |
| `PASSIVE_MODE_WORKFLOW_ID_<n>` | Workflow ID for unit n | `PASSIVE_MODE_WORKFLOW_ID` | No | From browser workflows URL, e.g. http://hostname/workflows/**0198eb49-3ec3-7496-8e3f-42b450b4f1c4** |
| `PASSIVE_MODE_SCAN_NAME_<n>` | Scan name for unit n | `PASSIVE_MODE_SCAN_NAME` | No | Any text, see the characters below |
| `PASSIVE_MODE_PRIORITY_<n>` | Scan priority for unit n | `PASSIVE_MODE_PRIORITY` | No | 2 - High, 1 - Medium, 0 - Low |
| `PASSIVE_MODE_WORKFLOW_ID` | Workflow ID for every unit that has none of its own | None | If a unit has no numbered one | As above |
| `PASSIVE_MODE_SCAN_NAME` | Scan name for every unit that has none of its own | None | If a unit has no numbered one | As above |
| `PASSIVE_MODE_PRIORITY` | Priority for every unit that has none of its own | 2 | No | As above |
| `PASSIVE_MODE_STORAGE_ID` | A single storage unit without a number, as in earlier versions of this script | None | No | As above |

A settings file written for an earlier version of the script (`PASSIVE_MODE_STORAGE_ID`, `PASSIVE_MODE_WORKFLOW_ID`, `PASSIVE_MODE_SCAN_NAME`, no numbers) keeps working unchanged, with one exception: with `https://` URLs and a self-signed certificate or an internal CA, add `PASSIVE_MODE_CA_FILE`. Earlier versions did not check the certificate; this one stops at start when the check fails. See [HTTPS certificates](#https-certificates).

MDSS does not accept these characters in a scan name:

```
@ # $ % & * " ' ; : . | , { } ? + = > < ` ~ ^ [ ] ! \
```

## Configuration

### Settings file

Create a settings file, for example `/etc/mdss-active-passive/settings.env`. Write one `NAME=value` per line, **without** `export` and without quotes. Use only letters, digits and `_ - . : /` in the values (`failover_unit_1`, not `failover unit 1`): the same file then works with systemd, with `docker run --env-file` and in a shell. Any other character (a space, `$`, `&`, `;`, `#`, `(`, a quote or a backslash) is not read the same way by all three, and the shell command under [Running the Script](#running-the-script) can stop on it or leave settings unset. If a value needs such a character, run the script with systemd or Docker and check the value in the start-up log.

Example for three storage units. Units 1 and 2 share a workflow, unit 3 has its own workflow and priority:

```
PASSIVE_MODE_ACTIVE_URL=https://mdss-active.example.com
PASSIVE_MODE_ACTIVE_PORT=443
PASSIVE_MODE_PASSIVE_URL=https://mdss-passive.example.com
PASSIVE_MODE_PASSIVE_PORT=443
PASSIVE_MODE_API_KEY=your-api-key-here
PASSIVE_MODE_WORKFLOW_ID=workflow-id-for-units-1-and-2
PASSIVE_MODE_STORAGE_ID_1=storage-unit-id-1
PASSIVE_MODE_SCAN_NAME_1=failover_unit_1
PASSIVE_MODE_STORAGE_ID_2=storage-unit-id-2
PASSIVE_MODE_SCAN_NAME_2=failover_unit_2
PASSIVE_MODE_STORAGE_ID_3=storage-unit-id-3
PASSIVE_MODE_WORKFLOW_ID_3=workflow-id-for-unit-3
PASSIVE_MODE_SCAN_NAME_3=failover_unit_3
PASSIVE_MODE_PRIORITY_3=1
```

The file holds an API key: make it readable only by the user that runs the script (`chmod 600`).

### HTTPS certificates

With `https://` URLs the script checks each instance's certificate and that it is valid for the host name in the URL. If the check fails, nothing is sent to that instance, the API key included, and the log says why.

- **Certificate from a public CA:** nothing to set. The script trusts the public CA list that comes with the Python `requests` library, not the certificates installed in the operating system.
- **Self-signed certificate or internal CA:** set `PASSIVE_MODE_CA_FILE` to a PEM file with the certificate(s) to trust.
  - Internal CA: the CA certificate, also when it is already installed in the operating system's trust store.
  - Self-signed: the instance's own certificate, the `ssl.crt` configured for HTTPS on that instance. When the two instances have different self-signed certificates, put both in one file:
    ```bash
    cat active-ssl.crt passive-ssl.crt > /etc/mdss-active-passive/ca.pem
    ```
    ```
    PASSIVE_MODE_CA_FILE=/etc/mdss-active-passive/ca.pem
    ```
  - The certificate must list the host name used in the URL as a subject alternative name. A certificate with only a common name, or a URL with an IP address the certificate does not list, fails the check.
- **Test setups only:** `PASSIVE_MODE_TLS_VERIFY=false` skips the check and logs a warning at every start. Anyone on the network path can then read the API key or answer the health check in place of the active instance.

What happens when a certificate fails the check:

- **At start**, on either instance: the script stops with a message naming the instance. The mistake is found before an outage.
- **At start**, a `PASSIVE_MODE_CA_FILE` that is missing, empty or not in PEM format stops the script.
- **While running**, on the active instance (for example an expired certificate): the check counts as failed, like any other failed check, so the passive scans start after the threshold.
- **While running**, on the passive instance: the scan start fails, is logged, and is tried again at the next check.

Only a failed certificate or host name check is treated this way. Any other connection problem, a failed TLS handshake included, means the instance cannot be reached.

Requests that carry the API key do not follow redirects, because a redirect could take the key to another host or to plain HTTP. Set the passive URL and port to the final address (for example `https://` and 443 when the instance redirects HTTP to HTTPS).

The health check of an `https://` active URL does not follow redirects either: a redirect to plain HTTP would return an answer the certificate check no longer protects. It counts as a failed check, so set the active URL and port to the final address too.

`http://` URLs work as before, without any check: the API key then crosses the network in clear text.

## Usage

### Running the Script

1. **Load the settings file into the shell:**
   ```bash
   set -a; . /etc/mdss-active-passive/settings.env; set +a
   ```

2. **Run the script:**
   ```bash
   python3 active-passive.py
   ```

3. **Run in background:**
   ```bash
   nohup python3 active-passive.py > active-passive.log 2>&1 &
   ```

### Running as a Service

To run the script as a systemd service, create `/etc/systemd/system/active-passive-monitor.service`. `EnvironmentFile` reads the settings file above as it is (systemd ignores lines that start with `export`, so the file must not use it):

```ini
[Unit]
Description=Active-Passive Monitor
After=network-online.target
Wants=network-online.target

[Service]
Type=simple
User=monitor
WorkingDirectory=/opt/mdss-active-passive
EnvironmentFile=/etc/mdss-active-passive/settings.env
ExecStart=/usr/bin/python3 /opt/mdss-active-passive/active-passive.py
Restart=always
RestartSec=10

[Install]
WantedBy=multi-user.target
```

Create the user and the folders, then enable and start the service:
```bash
sudo useradd --system --no-create-home monitor
sudo install -d /opt/mdss-active-passive /etc/mdss-active-passive
sudo install -m 755 active-passive.py /opt/mdss-active-passive/
sudo install -m 600 -o monitor settings.env /etc/mdss-active-passive/settings.env
sudo systemctl daemon-reload
sudo systemctl enable --now active-passive-monitor
sudo journalctl -u active-passive-monitor -f
```

## What the script checks at start

- **Settings.** It lists the storage units it found. It stops with a message naming the unit and the setting when a unit has no workflow ID or scan name (numbered or shared), when two settings define the same unit (`_2` and `_02`), when two units have the same storage unit ID, or when a priority is not 0, 1 or 2. It warns about a numbered setting whose unit has no `PASSIVE_MODE_STORAGE_ID_<n>`, and about a scan name with characters MDSS does not accept.
- **Certificates.** With HTTPS, it stops when the certificate of either instance fails the check.
- **Storage units and workflows.** It asks the passive instance for each unit's storage unit and workflow and logs an error naming the unit when one is missing. The script keeps running and the other units stay protected. An instance that cannot be reached at start is logged as a warning.

## Monitoring and Logs

The script provides detailed logging including:
- Startup configuration information and the list of storage units
- Health check results with response codes
- Failure count tracking
- Passive scan start, failure and retry events, each naming the unit (number and scan name)
- Recovery notifications

### Sample Log Output

```
2024-01-15 10:30:00 - __main__ - INFO - Monitoring active instance: https://mdss-active.example.com:443
2024-01-15 10:30:00 - __main__ - INFO - Passive instance: https://mdss-passive.example.com:443
2024-01-15 10:30:00 - __main__ - INFO - Check interval: 60 seconds
2024-01-15 10:30:00 - __main__ - INFO - Failure threshold: 3 consecutive failures
2024-01-15 10:30:00 - __main__ - INFO - Storage units: 2
2024-01-15 10:30:00 - __main__ - INFO - Unit 1 (failover_unit_1): storage unit 0198eb49-3ed3-753b-a46a-260feee38bd3, workflow 0198eb49-3ec3-7496-8e3f-42b450b4f1c4, priority 2
2024-01-15 10:30:00 - __main__ - INFO - Unit 2 (failover_unit_2): storage unit 0198eb49-41aa-7c1e-9d0b-5f2c7a8e1b34, workflow 0198eb49-3ec3-7496-8e3f-42b450b4f1c4, priority 2
2024-01-15 10:30:00 - __main__ - INFO - Starting active-passive monitoring...
2024-01-15 10:30:01 - __main__ - INFO - Health check response: 200 - 
2024-01-15 10:31:01 - __main__ - WARNING - Active instance check failed (1/3)
2024-01-15 10:32:01 - __main__ - WARNING - Active instance check failed (2/3)
2024-01-15 10:33:01 - __main__ - WARNING - Active instance check failed (3/3)
2024-01-15 10:33:01 - __main__ - WARNING - Failure threshold reached (3), triggering scan on passive instance...
2024-01-15 10:33:02 - __main__ - INFO - Unit 1 (failover_unit_1): Successfully triggered scan on passive instance: 200
2024-01-15 10:33:02 - __main__ - INFO - Unit 1 (failover_unit_1): Passive scan triggered successfully
2024-01-15 10:33:02 - __main__ - INFO - Unit 2 (failover_unit_2): Successfully triggered scan on passive instance: 200
2024-01-15 10:33:02 - __main__ - INFO - Unit 2 (failover_unit_2): Passive scan triggered successfully
```

## Troubleshooting

### Common Issues

1. **Missing environment variables:**
   - Error: `Missing required environment variables: PASSIVE_MODE_API_KEY`, or `Unit 3: missing PASSIVE_MODE_WORKFLOW_ID_3 or PASSIVE_MODE_WORKFLOW_ID`
   - Solution: Set the named setting. Under systemd, check that the settings file has no `export` at the start of its lines

2. **Connection timeouts:**
   - Error: `Active instance health check failed: HTTPSConnectionPool timeout`
   - Solution: Check network connectivity or increase `PASSIVE_MODE_TIMEOUT`

3. **Certificate errors:**
   - Error: `The certificate of the passive instance failed the check: ... certificate verify failed`
   - Solution: Set `PASSIVE_MODE_CA_FILE`, and use the host name the certificate was issued for. See [HTTPS certificates](#https-certificates)

4. **API authentication failures:**
   - Error: `Failed to trigger scan on passive instance: 401`
   - Solution: Verify the API key belongs to the passive instance and has the permissions listed above. A `403` on the scan start means the key's user has no write access to that storage unit

5. **A unit does not start:**
   - Error: `Unit 2 (failover_unit_2): storage unit not found or not readable on the passive instance (404)` at start, or `Unit 2 (failover_unit_2): Failed to trigger scan on passive instance: 400` during an outage
   - Solution: Use the IDs of the passive instance (they differ from the active instance's), and a scan name without the characters listed above

## Limitations

- The health route answers as long as the MDSS web server and API gateway run. It does not show whether the services behind them work.
- When the active instance recovers, the scans started on the passive instance keep running until they are stopped there. At the next outage the script finds them running and leaves them as they are (a warning per unit): MDSS does not change the workflow or priority of a running Real-Time Processing scan.

## Security Considerations

- Use HTTPS for both instances, and leave the certificate check on
- Store API keys securely and avoid committing them to version control
- Use appropriate file permissions for configuration files (600 or 640)
- Regularly rotate API keys
- Monitor logs for unauthorized access attempts

## Related: event-based RTP with failover (AWS Lambda)

For real-time (event-based) processing of S3 events with failover between MDSS instances, see [`lambda-failover/`](lambda-failover/README.md).

## Related: event-based RTP for on-premises S3 storage (Dell ObjectScale, NetApp StorageGRID)

For real-time (event-based) processing of new objects on on-premises S3-compatible storage that sends S3 event notifications to a webhook (Dell ObjectScale, NetApp StorageGRID, MinIO), see [`s3-event-relay/`](s3-event-relay/README.md).
