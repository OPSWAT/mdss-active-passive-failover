"""
MDSS event-based real-time processing relay for on-premises S3-compatible storage.

Storage S3 event notification -> this relay -> MDSS /api/webhook/realtime

Dell ObjectScale (4.1+), NetApp StorageGRID (12.0+), MinIO and any other storage that sends the
AWS S3 notification format (a JSON body with a "Records" list) to a webhook can point at this
relay. For every new object it finds the MDSS storage units that watch that bucket and folder with
Event-Based real-time processing, and makes the same webhook call as MDSS's AWS Lambda example.
You give it only the MDSS address and an API key: it reads the units from MDSS.

Usage
  python s3_event_relay.py [--config PATH]

Configuration
  config.ini next to this script (or the file given with --config), laid out like the config.ini of
  the OPSWAT SMB and ONTAP connectors; see config.example.ini. An environment variable named
  S3_RELAY_<KEY> (for example S3_RELAY_APIKEY) overrides that key.

  [MetaDefender Storage Security]
  IP                            MDSS address: IP or host name, no scheme, port or path (required)
  Port                          MDSS HTTP port (required)
  PortSsl                       MDSS HTTPS port, default 443
  IgnoreCertErrors              1 accepts an untrusted MDSS certificate, default 0
  Apikey                        MDSS API key; its user needs Workflows Read, Accounts Read and View on the
                                storage units (required)

  [Settings]
  ListenHost, ListenPort        where the storage sends its notifications, default 0.0.0.0 and 8080
  StorageSyncIntervalInSeconds  how often the units are read from MDSS, default 30; a unit gets events once
                                a read has found it
  RequestTimeoutInSeconds       time each MDSS call may take, default 10
  DecodeObjectKeys              1 URL-decodes object names, as AWS-format senders encode them, default 1;
                                0 for Dell ObjectScale, which sends them as they are
  AccountIds                    ;-separated MDSS account IDs: only their units are used
  LogPath                       log folder, default "logs" next to this script
  LogLevel                      Verbose, Debug, Information, Warning, Error or Fatal, default
                                Information; Debug and Verbose also log every request the storage sends
  LogRetentionCountInFiles      log files kept, default 7
  LogMaxFileSizeInMegabytes     size at which a log file rolls over, default 100

  A missing or unusable required value stops the relay; an unusable optional value falls back to its
  default and the log says so. Relative paths are taken from this script's folder.

HTTP or HTTPS
  The relay first asks GET /api/health on Port, without the API key. A redirect to HTTPS on the same
  host, or a transport failure of the HTTP port (or no answer at all, on this first check), moves it to
  HTTPS on PortSsl once /api/health answers successfully there (another service on that port does not
  count), for good: saved as state/mdss-https (delete it to let the relay try HTTP again). A certificate
  failure is never retried over HTTP, and a redirect to another host is not followed.

Logs
  relay-YYYYMMDD.log in LogPath, rolled daily and at LogMaxFileSizeInMegabytes (relay-YYYYMMDD_001.log
  and so on); the newest LogRetentionCountInFiles files are kept. A warning or error identical to one
  already in the current file is not written again until the file rolls. The console shows the log too
  when the relay runs in a terminal. A relay that cannot start writes why to the default log folder.

Rules
  * Only ObjectCreated events (Put, Post, Copy, CompleteMultipartUpload) are forwarded. Other
    events are answered 200 and ignored: deletes, delete markers and restores, and the tag,
    retention and legal-hold changes MinIO reports as ObjectCreated (s3:ObjectCreated:PutTagging and
    others). MDSS's webhook means "scan this object": a forwarded delete would only become a "file
    not found" failure, and a forwarded tag change would rescan the object, again and again when the
    workflow tags the files it scans.
  * A unit matches when its bucket is the event's bucket and the key is under its folder, by
    MDSS's own rule. Every matching unit gets one call; MDSS checks the folder again itself.
  * The units are read every StorageSyncIntervalInSeconds. An event no unit in the last list
    matches is answered 200 and not forwarded, so a unit started or recreated a moment ago gets
    events once the next read has found it. The same goes for a unit whose scan MDSS answers is gone.
  * Answers to the storage:
      200  forwarded, or nothing a resend would fix (no matching unit, the unit's scan was stopped,
           MDSS refused the event)
      400  the body is not an S3 notification, or it is too large
      503  MDSS could not take a call now (5xx, timeout, 401/403, no valid licence, a 404 that
           does not say the scan is gone), or the unit list has not loaded yet; the storage sends the
           notification again later. Records of that request that were already forwarded are then
           scanned twice.
  * A storage connection that sends nothing for 2 minutes is closed.

Extending
  * Other routing (per endpoint, per tag): change `UnitCatalog.match`.
  * Other event types: change `is_wanted_event`.
"""
import argparse
import configparser
import http.client
import http.server
import ipaddress
import json
import logging
import os
import re
import signal
import socket
import ssl
import sys
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from collections import namedtuple
from urllib.parse import unquote_plus

log = logging.getLogger("s3_event_relay")

LOG_FORMAT = "%(asctime)s - %(levelname)s - %(message)s"
HEALTH_PATH = "/api/health"
WEBHOOK_PATH = "/api/webhook/realtime"
ACCOUNTS_PATH = "/api/account"
PROTOCOL_S3 = 3                 # MDSS's protocol type for Amazon S3 and S3 Compatible accounts
PAGE_SIZE = 100                 # accounts per page of the unit list
MAX_BODY_BYTES = 10 * 1024 * 1024
FIRST_LOAD_RETRY = 5.0          # seconds between unit-list reads until the first one succeeds
KEY_STATUSES = {401, 403}       # the API key is refused: fixable, so the storage should resend
BUSY_STATUSES = {408, 429}      # MDSS asks to come back later
REDIRECT_STATUSES = {301, 302, 303, 307, 308}
DEBUG_BODY_LIMIT = 64 * 1024    # bytes of each request body written to the debug log
INBOUND_TIMEOUT = 120           # seconds a storage connection may send nothing before it is closed
# Only this 404 from the webhook means the unit's Event-Based scan is gone. MDSS answers the others, its "storage
# not found" too, also when a lookup inside MDSS failed: resend later. A unit that really is deleted leaves the
# unit list at the next read, and the resent event is then answered 200.
GONE_KEY = "REST_API_MSG_FAILED_STORAGE_RTP_SCAN_NOT_FOUND"
# MDSS answers this 400 while its licence is not valid: fixable, like a refused API key.
LICENSE_KEY = "REST_API_MSG_WEBHOOK_FAILED_LICENSE_NOT_VALID"

CONFIG_FILE_NAME = "config.ini"
MDSS_SECTION = "MetaDefender Storage Security"
SETTINGS_SECTION = "Settings"
KNOWN_KEYS = {
    MDSS_SECTION: ("IP", "Port", "PortSsl", "IgnoreCertErrors", "Apikey"),
    SETTINGS_SECTION: ("ListenHost", "ListenPort", "StorageSyncIntervalInSeconds", "RequestTimeoutInSeconds",
                       "DecodeObjectKeys", "AccountIds", "LogPath", "LogLevel", "LogRetentionCountInFiles",
                       "LogMaxFileSizeInMegabytes"),
}
ENV_PREFIX = "S3_RELAY_"
LOG_LEVELS = {"Verbose": logging.DEBUG, "Debug": logging.DEBUG, "Information": logging.INFO,
              "Warning": logging.WARNING, "Error": logging.ERROR, "Fatal": logging.CRITICAL}
LOG_DIRECTORY = "logs"
LOG_FILE_PREFIX = "relay"
DEFAULT_LOG_FILES = 7
DEFAULT_LOG_FILE_MB = 100
STATE_DIRECTORY = "state"
HTTPS_MARKER = "mdss-https"


class ConfigError(Exception):
    pass


class SendError(Exception):
    """MDSS cannot take the call now (5xx, timeout, connection error)."""


class ClientError(Exception):
    """4xx from MDSS."""

    def __init__(self, status, message, response_key=None):
        super().__init__(f"HTTP {status} {message}")
        self.status = status
        self.response_key = response_key


class BadRequest(Exception):
    """The incoming request cannot be read as a notification."""


# ----------------------------------------------------------------- configuration
Settings = namedtuple("Settings", [
    "host", "port", "port_ssl", "ignore_cert_errors", "api_key", "listen_host", "listen_port",
    "sync_interval", "request_timeout", "decode_keys", "account_ids", "log_path", "log_level",
    "log_level_name", "log_files", "log_file_mb"])

_HOST_LABEL = re.compile(r"(?!-)[A-Za-z0-9-]{1,63}(?<!-)$")


def script_directory():
    return os.path.dirname(os.path.abspath(__file__))


def default_config_path():
    return os.path.join(script_directory(), CONFIG_FILE_NAME)


def is_host(text):
    """An IP address or a host name, with no scheme, port, path, underscore or trailing dot."""
    try:
        ipaddress.ip_address(text)
        return True
    except ValueError:
        pass
    return 0 < len(text) <= 253 and all(_HOST_LABEL.match(label) for label in text.split("."))


def read_config_file(path):
    """The known keys of an INI file as {key: value}, and warnings for what is not used.
    Section and key names are case-insensitive."""
    parser = configparser.ConfigParser(interpolation=None)  # a "%" in an API key stays as it is
    parser.optionxform = str  # keep names as written, for the warnings; they are matched case-insensitively
    try:
        with open(path, encoding="utf-8-sig") as f:
            parser.read_file(f)
    except OSError as e:
        raise ConfigError(f"cannot read the config file {path}: {e.strerror}")
    except UnicodeDecodeError:
        raise ConfigError(f"config file {path} is not UTF-8: save it as UTF-8")
    except configparser.Error as e:
        # Not the parser's own message: it quotes the line, which may hold the API key.
        lines = [n for n, _ in getattr(e, "errors", [])] or [getattr(e, "lineno", "?")]
        raise ConfigError(f"config file {path}, line {', '.join(map(str, lines))}: {type(e).__name__}; each setting "
                          f"goes once, on one line, as Key=value under its [section]")
    known = {section.casefold(): {key.casefold(): key for key in keys} for section, keys in KNOWN_KEYS.items()}
    values, warnings = {}, []
    for section in parser.sections():
        keys = known.get(section.strip().casefold())
        if keys is None:
            warnings.append(f"section [{section}] of {path} is not used")
            continue
        for name, value in parser.items(section):
            key = keys.get(name.casefold())
            if key is None:
                warnings.append(f"setting {name} in [{section}] of {path} is not used")
                continue
            values[key] = value.strip()
    return values, warnings


def environment_overrides(env):
    """S3_RELAY_<KEY> variables that are set, as {key: value}."""
    return {key: env[ENV_PREFIX + key.upper()].strip()
            for keys in KNOWN_KEYS.values() for key in keys
            if env.get(ENV_PREFIX + key.upper(), "").strip()}


class _Reader:
    """Reads values: a bad required value is an error, a bad optional value a warning that names the
    default used instead."""

    def __init__(self, values):
        self.values, self.errors, self.warnings = values, [], []

    def text(self, key):
        return self.values.get(key, "").strip()

    def required_integer(self, key, low, high):
        text = self.text(key)
        if not re.fullmatch(r"[+-]?\d+", text) or not low <= int(text) <= high:
            self.errors.append(f"{key} must be an integer in [{low},{high}], got {text!r}")
            return None
        return int(text)

    def integer(self, key, low, high, default):
        text = self.text(key)
        if not text:
            return default
        if not re.fullmatch(r"[+-]?\d+", text) or not low <= int(text) <= high:
            self.warnings.append(f"{key} must be an integer in [{low},{high}], got {text!r}. Using the default: {default}")
            return default
        return int(text)

    def flag(self, key, default):
        text = self.text(key).lower()
        if not text:
            return default
        if text in ("1", "true", "yes", "on"):
            return True
        if text in ("0", "false", "no", "off"):
            return False
        self.warnings.append(f"{key} must be 0 or 1, got {text!r}. Using the default: {int(default)}")
        return default

    def log_level(self, key, default):
        text = self.text(key)
        if not text:
            return default
        for name in LOG_LEVELS:
            if name.casefold() == text.casefold():
                return name
        self.warnings.append(f"{key} must be one of {', '.join(LOG_LEVELS)}, got {text!r}. Using the default: {default}")
        return default


def load_settings(file_values=None, env=None, base_directory=None):
    """The settings from the config file's values and the S3_RELAY_ environment variables, and the
    warnings about values replaced by their defaults. ConfigError names every unusable required value."""
    values = dict(file_values or {})
    values.update(environment_overrides(os.environ if env is None else env))
    base = base_directory or script_directory()
    r = _Reader(values)

    host = r.text("IP")
    if not is_host(host):
        r.errors.append(f"IP must be an IP address or a host name, with no scheme, port or path, got {host!r}")
    port = r.required_integer("Port", 1, 65535)
    api_key = r.text("Apikey")
    if not api_key:
        r.errors.append("Apikey is empty")
    elif not all("!" <= c <= "~" for c in api_key):
        r.errors.append("Apikey contains a space, a line break or another character no API key has")

    log_path = r.text("LogPath")
    if log_path and not os.path.isabs(log_path):
        log_path = os.path.join(base, log_path)
    level_name = r.log_level("LogLevel", "Information")
    account_ids = frozenset(i.strip() for i in re.split(r"[;,]", r.text("AccountIds")) if i.strip())

    settings = Settings(
        host=host,
        port=port,
        port_ssl=r.integer("PortSsl", 1, 65535, 443),
        ignore_cert_errors=r.flag("IgnoreCertErrors", False),
        api_key=api_key,
        listen_host=r.text("ListenHost") or "0.0.0.0",
        listen_port=r.integer("ListenPort", 1, 65535, 8080),
        sync_interval=r.integer("StorageSyncIntervalInSeconds", 1, 86400, 30),
        request_timeout=r.integer("RequestTimeoutInSeconds", 1, 300, 10),
        decode_keys=r.flag("DecodeObjectKeys", True),
        account_ids=account_ids or None,
        log_path=log_path or None,
        log_level=LOG_LEVELS[level_name],
        log_level_name=level_name,
        log_files=r.integer("LogRetentionCountInFiles", 1, 200, DEFAULT_LOG_FILES),
        log_file_mb=r.integer("LogMaxFileSizeInMegabytes", 1, 1024, DEFAULT_LOG_FILE_MB))
    if r.errors:
        raise ConfigError("; ".join(r.errors))
    return settings, r.warnings


def describe(settings, log_folder):
    return (f"MDSS {settings.host} port {settings.port}, SSL port {settings.port_ssl}, ignore certificate errors "
            f"{int(settings.ignore_cert_errors)}, API key set; listening on {settings.listen_host}:{settings.listen_port}; "
            f"units read every {settings.sync_interval} s; MDSS timeout {settings.request_timeout} s; object keys "
            f"{'decoded' if settings.decode_keys else 'used as sent'}; accounts "
            f"{', '.join(sorted(settings.account_ids)) if settings.account_ids else 'all'}; log level "
            f"{settings.log_level_name}, log folder '{log_folder or 'none, console only'}', "
            f"{settings.log_files} files of {settings.log_file_mb} MB")


# ----------------------------------------------------------------- MDSS client
def _short(text, limit=300):
    text = " ".join((text or "").split())
    return text if len(text) <= limit else text[:limit] + "..."


def key_problem(status, permission):
    if status == 401:
        return "the API key is invalid, expired or revoked"
    return f"the API key's user lacks {permission}"


def _error_text(error):
    reason = error.reason if isinstance(error, urllib.error.URLError) else error
    return f"{type(reason).__name__}: {reason}"


def _response_key(text):
    """MDSS's responseKey from an error answer, or None."""
    try:
        doc = json.loads(text)
    except ValueError:
        return None
    key = doc.get("responseKey") if isinstance(doc, dict) else None
    return key if isinstance(key, str) else None


def _transport_failure(error):
    """The HTTP port failed below HTTP (refused, reset, not HTTP at all): what a TLS-only port produces."""
    reason = error.reason if isinstance(error, urllib.error.URLError) else error
    return (isinstance(reason, (ConnectionError, http.client.BadStatusLine))
            and not isinstance(reason, ssl.SSLError))


def _timed_out(error):
    """The HTTP port did not answer in time: what a firewall that drops its packets produces."""
    reason = error.reason if isinstance(error, urllib.error.URLError) else error
    return isinstance(reason, (TimeoutError, socket.timeout))


class _NoRedirect(urllib.request.HTTPRedirectHandler):
    """Redirects are answered, not followed: following one turns a POST into a GET, and it could send
    the API key to another host."""

    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


class MdssClient:
    """Calls MDSS with the API key in the ApiKey header, over HTTP or HTTPS (see the module
    docstring)."""

    def __init__(self, settings, https_marker=None):
        self._host = settings.host
        self._ports = {False: settings.port, True: settings.port_ssl}
        self._api_key = settings.api_key
        self._timeout = settings.request_timeout
        self._marker = https_marker
        self._secure = bool(https_marker) and os.path.isfile(https_marker)
        self._scheme_known = self._secure
        self._lock = threading.Lock()
        context = ssl.create_default_context()
        if settings.ignore_cert_errors:
            context.check_hostname = False
            context.verify_mode = ssl.CERT_NONE
        # MDSS is called directly: a proxy from http_proxy or the Windows settings would get the API key.
        self._opener = urllib.request.build_opener(urllib.request.ProxyHandler({}), _NoRedirect(),
                                                   urllib.request.HTTPSHandler(context=context))

    @property
    def scheme(self):
        return "https" if self._secure else "http"

    def call(self, method, path, body=None):
        """MDSS's parsed JSON answer (None when empty). ClientError on 4xx, SendError otherwise."""
        self._learn_scheme()
        secure = self._secure
        try:
            status, headers, text = self._open(secure, method, path, body)
        except Exception as e:
            if secure or not _transport_failure(e):
                raise SendError(_error_text(e))
            self._move_to_https(f"the HTTP port failed ({_error_text(e)})", first_error=e)
            return self.call(method, path, body)
        if status in REDIRECT_STATUSES:
            location = headers.get("Location", "")
            if secure or not self._is_https_here(location):
                raise SendError(f"MDSS redirects {path} to {location!r}, another host than IP: set IP to that host")
            self._move_to_https("MDSS redirects HTTP to HTTPS")
            return self.call(method, path, body)
        if 400 <= status < 500:
            raise ClientError(status, _short(text), _response_key(text))
        if not 200 <= status < 300:
            raise SendError(f"HTTP {status} {_short(text)}")
        if not text.strip():
            return None
        try:
            return json.loads(text)
        except ValueError:
            raise SendError(f"answer is not JSON: {_short(text)}")

    def list_accounts(self, start_index):
        query = urllib.parse.urlencode({"protocolType": PROTOCOL_S3, "startIndex": start_index,
                                        "count": PAGE_SIZE, "includeStorages": "true"})
        return self.call("GET", f"{ACCOUNTS_PATH}?{query}")

    def send_event(self, storage_client_id, record):
        # The same body as the AWS Lambda example (lambda-failover/lambda_function.py).
        return self.call("POST", WEBHOOK_PATH, {"metadata": json.dumps(record),
                                                "storageClientId": storage_client_id})

    def _url(self, secure, path):
        host = f"[{self._host}]" if ":" in self._host else self._host
        return f"{'https' if secure else 'http'}://{host}:{self._ports[secure]}{path}"

    def _open(self, secure, method, path, body=None, with_key=True):
        """(status, headers, text); a redirect or an HTTP error comes back as its status."""
        data = None if body is None else json.dumps(body).encode("utf-8")
        headers = {"Accept": "application/json"}
        if with_key:
            headers["ApiKey"] = self._api_key
        if data is not None:
            headers["Content-Type"] = "application/json"
        req = urllib.request.Request(self._url(secure, path), data=data, headers=headers, method=method)
        try:
            with self._opener.open(req, timeout=self._timeout) as r:
                return r.status, r.headers, r.read().decode("utf-8", "replace")
        except urllib.error.HTTPError as e:
            try:  # the body is only diagnostic; the status code decides what happens
                text = e.read().decode("utf-8", "replace")
            except Exception:
                text = ""
            finally:
                e.close()
            return e.code, e.headers, text

    def _is_https_here(self, location):
        parts = urllib.parse.urlsplit(location)
        return parts.scheme == "https" and (parts.hostname or "").lower() == self._host.lower()

    def _learn_scheme(self):
        """Before any request carries the API key: GET /api/health without it, on HTTP."""
        if self._scheme_known:
            return
        with self._lock:
            if self._scheme_known:
                return
            try:
                status, headers, _ = self._open(False, "GET", HEALTH_PATH, with_key=False)
            except Exception as e:
                # Only this first check also counts a timeout: a blocked HTTP port drops packets rather than
                # refusing them. Later, a timeout more likely means a busy MDSS than the wrong port.
                if not (_transport_failure(e) or _timed_out(e)):
                    raise SendError(_error_text(e))
                self._move_to_https(f"the HTTP port failed ({_error_text(e)})", first_error=e, locked=True)
                return
            if status in REDIRECT_STATUSES:
                location = headers.get("Location", "")
                if not self._is_https_here(location):
                    raise SendError(f"MDSS redirects {HEALTH_PATH} to {location!r}, another host than IP: set IP to that host")
                self._move_to_https("MDSS redirects HTTP to HTTPS", locked=True)
                return
            self._scheme_known = True

    def _move_to_https(self, why, first_error=None, locked=False):
        if not locked:
            with self._lock:
                return self._move_to_https(why, first_error, locked=True)
        if self._secure:
            return
        port = self._ports[True]
        first = f"{_error_text(first_error)}; " if first_error is not None else ""
        try:
            status, _, _ = self._open(True, "GET", HEALTH_PATH, with_key=False)
        except Exception as e:
            raise SendError(f"{first}HTTPS on port {port} failed too: {_error_text(e)}")
        # Only MDSS's own health answer counts: while MDSS is down, another HTTPS service on that port
        # (a reverse proxy, a Kubernetes ingress) must not make the relay move there for good.
        if not 200 <= status < 300:
            raise SendError(f"{first}HTTPS on port {port} answered {HEALTH_PATH} with {status}, not as MDSS does; "
                            f"staying on HTTP")
        self._secure = self._scheme_known = True
        log.warning("%s: switched to HTTPS on port %d, for good", why, port)
        if self._marker:
            try:
                os.makedirs(os.path.dirname(self._marker), exist_ok=True)
                with open(self._marker, "w", encoding="utf-8") as f:
                    f.write("MDSS answered over HTTPS. Delete this file to let the relay try HTTP again.\n")
            except OSError as e:
                log.warning("cannot save %s (%s): after a restart the relay asks MDSS over HTTP again", self._marker, e)


# ----------------------------------------------------------------- unit catalog
Unit = namedtuple("Unit", "storage_client_id name account_id bucket folder")


def is_under_folder(key, folder):
    """MDSS's folder rule: an empty folder is the whole bucket; otherwise the folder without its
    slashes, plus "/", must start the key without its leading slashes. Case-sensitive. A folder of
    only slashes counts as the whole bucket here; MDSS checks the folder again itself."""
    if folder is None or not folder.strip():
        return True
    prefix = folder.strip("/")
    if not prefix:
        return True
    return key.lstrip("/").startswith(prefix + "/")


LISTED_UNITS = 10  # units named in an Information line; with thousands of units the full list goes to Debug


def _unit_name(u):
    return f"{u.name} (s3://{u.bucket}/{u.folder.strip('/')})"


def _unit_list(units):
    shown = ", ".join(_unit_name(u) for u in units[:LISTED_UNITS])
    return shown + (f" and {len(units) - LISTED_UNITS} more" if len(units) > LISTED_UNITS else "")


class UnitCatalog:
    """The storage units that run Event-Based real-time processing, by bucket name."""

    def __init__(self, client, account_ids=None):
        self._client = client
        self._account_ids = account_ids
        self._by_bucket = {}
        self._loaded = False
        self._lock = threading.Lock()

    @property
    def loaded(self):
        return self._loaded

    def units(self):
        return [u for units in self._by_bucket.values() for u in units]

    def match(self, bucket, key):
        return [u for u in self._by_bucket.get(bucket, ()) if is_under_folder(key, u.folder)]

    def load(self):
        """Read every page and swap the new map in whole; on any failure keep the old one."""
        with self._lock:
            return self._read_list_locked()

    def refresh_forever(self, stop, interval):
        # Until the first load succeeds, retry sooner than the normal interval.
        while not stop.wait(interval if self._loaded else min(interval, FIRST_LOAD_RETRY)):
            try:
                self.load()
            except Exception:  # this thread must not end: the list would stay as it is for good
                log.exception("unexpected error reading the unit list; trying again")

    def _read_list_locked(self):
        outcome = "keeping the previous list" if self._loaded else "will retry"
        try:
            units, accounts, storages = self._fetch()
        except ClientError as e:
            hint = f" ({key_problem(e.status, 'Accounts Read')})" if e.status in KEY_STATUSES else ""
            log.error("cannot read the unit list from MDSS%s, %s: %s", hint, outcome, e)
            return False
        except SendError as e:
            log.error("cannot read the unit list from MDSS, %s: %s", outcome, e)
            return False
        by_bucket = {}
        for u in units:
            by_bucket.setdefault(u.bucket, []).append(u)
        before = {u.storage_client_id: u for u in self.units()}
        first = not self._loaded
        self._by_bucket = by_bucket
        self._loaded = True
        after = {u.storage_client_id: u for u in units}
        if not units:
            if first or before:
                # MDSS leaves out of the list the units the API key's user cannot view.
                hidden = (f"; MDSS lists {accounts} S3 account(s) but no storage unit: if units exist, give the "
                          f"API key's user View on the storage units") if accounts and not storages else ""
                log.warning("no S3 unit runs Event-Based real-time processing%s; notifications are "
                            "answered but not forwarded", hidden)
        elif first:
            log.info("watching %d unit(s): %s", len(units), _unit_list(units))
        elif before.keys() != after.keys():
            added = [u for k, u in after.items() if k not in before]
            removed = [u for k, u in before.items() if k not in after]
            log.info("watching %d unit(s)%s%s", len(units),
                     f"; added {len(added)}: {_unit_list(added)}" if added else "",
                     f"; removed {len(removed)}: {_unit_list(removed)}" if removed else "")
        if (first or before.keys() != after.keys()) and len(units) > LISTED_UNITS:
            log.debug("all watched units: %s", ", ".join(_unit_name(u) for u in units))
        return True

    def _fetch(self):
        """The units that run Event-Based, and how many accounts and storage units (in any state) are listed."""
        units, accounts, storages, start = [], 0, 0, 0
        while True:
            page = self._client.list_accounts(start)
            if not isinstance(page, dict) or not isinstance(page.get("items"), list):
                raise SendError(f"unexpected unit-list answer: {_short(json.dumps(page))}")
            items = page["items"]
            for account in items:
                if not isinstance(account, dict):
                    continue
                if self._account_ids and account.get("id") not in self._account_ids:
                    continue
                listed = account.get("storages") or []
                accounts += 1
                storages += len(listed) if isinstance(listed, list) else 0
                units.extend(self._units_of(account))
            start += len(items)
            if not items or start >= int(page.get("totalCount") or 0):
                return units, accounts, storages

    @staticmethod
    def _units_of(account):
        account_id = account.get("id")
        out = []
        for s in account.get("storages") or []:
            if not isinstance(s, dict) or not s.get("isRtpEventBasedInProgress"):
                continue
            if not s.get("bucketName") or not s.get("storageClientId"):
                continue
            out.append(Unit(s["storageClientId"], s.get("name") or s["storageClientId"], account_id,
                            s["bucketName"], s.get("folderLocation") or ""))
        return out


# ----------------------------------------------------------------- notifications
CREATED_EVENTS = frozenset({"Put", "Post", "Copy", "CompleteMultipartUpload"})


def is_wanted_event(event_name):
    """ObjectCreated:Put (AWS, Dell, StorageGRID) or s3:ObjectCreated:Put (MinIO), and the
    Post, Copy and CompleteMultipartUpload variants. Not the tag, retention and legal-hold changes MinIO
    also files under ObjectCreated (s3:ObjectCreated:PutTagging and others): the content is the same, and
    a rescan that tags the object would report it again."""
    if not isinstance(event_name, str):
        return False
    _, created, kind = event_name.partition("ObjectCreated:")
    return bool(created) and kind in CREATED_EVENTS


def _where(record, decode_keys=True):
    try:
        key = record["s3"]["object"]["key"]
        return f"s3://{record['s3']['bucket']['name']}/{unquote_plus(key) if decode_keys else key}"
    except (KeyError, TypeError):
        return "an object"


class Relay:
    def __init__(self, client, catalog, decode_keys=True):
        self.client = client
        self.catalog = catalog
        self.decode_keys = decode_keys

    def handle(self, body):
        """Process one notification body; return (HTTP status, message) for the storage."""
        if not body.strip():
            log.info("empty request answered 200 (connection test)")
            return 200, "empty request"
        try:
            doc = json.loads(body)
        except ValueError:  # includes undecodable bytes
            log.warning("request that is not JSON answered 400: %r", body[:200])
            return 400, "not a JSON S3 event notification"
        if not isinstance(doc, dict):
            log.warning("JSON request that is not an object answered 400")
            return 400, "not an S3 event notification"
        records = doc.get("Records")
        if records is None:
            log.info("notification without Records answered 200 (test event %s)", doc.get("Event", ""))
            return 200, "no records"
        if not isinstance(records, list):
            log.warning("notification whose Records is not a list answered 400")
            return 400, "Records is not a list"

        wanted = []
        for record in records:
            name = record.get("eventName") if isinstance(record, dict) else None
            if is_wanted_event(name):
                wanted.append(record)
            else:
                log.info("ignored %s event for %s", name, _where(record, self.decode_keys))
        if not wanted:
            return 200, "nothing to forward"

        if not self.catalog.loaded:
            log.error("the unit list has not loaded from MDSS yet; answered 503 so the storage resends")
            return 503, "unit list not loaded yet"

        resend = False
        for record in wanted:
            resend = self._forward(record) or resend
        if resend:
            return 503, "MDSS could not take every event now; send again later"
        return 200, "ok"

    def _forward(self, record):
        """Send one record to every unit that watches it. True when the storage should resend."""
        try:
            bucket = record["s3"]["bucket"]["name"]
            key = record["s3"]["object"]["key"]
        except (KeyError, TypeError):
            bucket = key = None
        if not isinstance(bucket, str) or not isinstance(key, str) or not bucket or not key:
            log.warning("skipped a %s record without s3.bucket.name or s3.object.key", record.get("eventName"))
            return False
        if self.decode_keys:
            key = unquote_plus(key)
            record["s3"]["object"]["key"] = key

        units = self.catalog.match(bucket, key)
        if not units:
            log.info("no watched unit for s3://%s/%s, not forwarded", bucket, key)
            return False
        resend = False
        for unit in units:
            resend = self._send(unit, bucket, key, record) or resend
        return resend

    def _send(self, unit, bucket, key, record):
        """True when the storage should resend."""
        where = f"s3://{bucket}/{key} to unit {unit.name} ({unit.storage_client_id})"
        try:
            answer = self.client.send_event(unit.storage_client_id, record)
        except ClientError as e:
            if e.status == 404 and e.response_key == GONE_KEY:
                log.warning("MDSS has no Event-Based scan for %s any more (it was stopped); "
                            "dropped: %s", where, e)
                return False
            if e.status == 404:
                log.error("MDSS did not find the unit or could not look it up for %s; answered 503 so the storage "
                          "resends: %s", where, e)
                return True
            if e.status in KEY_STATUSES:
                log.error("MDSS refused the API key sending %s (%s); answered 503 so the storage resends: %s",
                          where, key_problem(e.status, "Workflows Read"), e)
                return True
            if e.response_key == LICENSE_KEY:
                log.error("MDSS has no valid licence to scan %s; answered 503 so the storage resends: %s", where, e)
                return True
            if e.status in BUSY_STATUSES:
                log.error("MDSS asked to retry %s later; answered 503: %s", where, e)
                return True
            log.error("MDSS refused %s; dropped: %s", where, e)
            return False
        except SendError as e:
            log.error("MDSS could not take %s; answered 503 so the storage resends: %s", where, e)
            return True
        correlation = answer.get("correlationId") if isinstance(answer, dict) else None
        log.info("forwarded %s, correlationId %s", where, correlation)
        return False


# ----------------------------------------------------------------- HTTP server
class RelayHandler(http.server.BaseHTTPRequestHandler):
    server_version = "s3-event-relay"
    protocol_version = "HTTP/1.1"
    # Each connection has its own thread. One that sends nothing for this long (an idle keep-alive connection,
    # or a body that stops arriving) is closed, so it cannot hold the thread and the socket for good. Longer
    # than the 90 s after which Go-based senders such as MinIO close their idle connections themselves.
    timeout = INBOUND_TIMEOUT

    def do_POST(self):
        try:
            body = self._read_body()
        except BadRequest as e:
            log.warning("request from %s answered 400: %s", self.client_address[0], e)
            self.close_connection = True  # the rest of the body may still be on the socket
            return self._answer(400, str(e))
        if log.isEnabledFor(logging.DEBUG):
            log.debug("request from %s: %s %s\n%s\n\n%s", self.client_address[0], self.command, self.path,
                      str(self.headers).strip(), body[:DEBUG_BODY_LIMIT].decode("utf-8", "replace"))
        try:
            status, message = self.server.relay.handle(body)
        except Exception:
            log.exception("unexpected error; answered 500 so the storage resends")
            status, message = 500, "internal error"
        self._answer(status, message)

    def do_GET(self):  # health probe
        catalog = self.server.relay.catalog
        message = (f"ok, watching {len(catalog.units())} unit(s)" if catalog.loaded
                   else "running, unit list not loaded yet")
        self._answer(200, message)

    def do_HEAD(self):
        self._answer(200, "ok", with_body=False)

    def log_message(self, fmt, *args):
        log.debug("%s %s", self.client_address[0], fmt % args)

    def _answer(self, status, message, with_body=True):
        data = json.dumps({"message": message}).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        if status == 503:
            self.send_header("Retry-After", "30")
        self.end_headers()
        if with_body:
            self.wfile.write(data)

    def _read_body(self):
        if "chunked" in self.headers.get("Transfer-Encoding", "").lower():
            return self._read_chunked()
        raw = self.headers.get("Content-Length")
        if raw is None:
            return b""
        try:
            length = int(raw)
        except ValueError:
            raise BadRequest(f"invalid Content-Length {raw!r}")
        if length < 0:
            raise BadRequest(f"invalid Content-Length {raw!r}")
        if length > MAX_BODY_BYTES:
            raise BadRequest(f"body of {length} bytes is over the {MAX_BODY_BYTES}-byte limit")
        body = self.rfile.read(length)
        if len(body) < length:
            raise BadRequest("body shorter than its Content-Length")
        return body

    def _read_chunked(self):
        parts, total = [], 0
        while True:
            line = self.rfile.readline(1024)
            if not line.endswith(b"\n"):
                raise BadRequest("malformed chunked body")
            try:
                size = int(line.split(b";", 1)[0].strip(), 16)
            except ValueError:
                raise BadRequest("malformed chunk size")
            if size < 0:
                raise BadRequest("malformed chunk size")
            if size == 0:
                break
            total += size
            if total > MAX_BODY_BYTES:
                raise BadRequest(f"chunked body over the {MAX_BODY_BYTES}-byte limit")
            chunk = self.rfile.read(size)
            if len(chunk) < size:
                raise BadRequest("truncated chunk")
            parts.append(chunk)
            self.rfile.readline(1024)  # the CRLF after each chunk
        while self.rfile.readline(8192) not in (b"\r\n", b"\n", b""):  # trailers
            pass
        return b"".join(parts)


class RelayServer(http.server.ThreadingHTTPServer):
    daemon_threads = True
    # Connections waiting to be accepted. The standard library's default of 5 is too small when many
    # storage nodes send at once.
    request_queue_size = 128
    # On Windows SO_REUSEADDR lets a second process take the same port: keep it off there.
    allow_reuse_address = os.name != "nt"

    def __init__(self, address, relay):
        if ":" in address[0]:
            self.address_family = socket.AF_INET6
        super().__init__(address, RelayHandler)
        self.relay = relay


# ----------------------------------------------------------------- logging
class RelayLogFile(logging.Handler):
    """relay-YYYYMMDD.log in a folder, rolled daily and at a size limit (relay-YYYYMMDD_001.log, ...),
    keeping the newest `keep` files. A warning or error identical to one already in the current file
    is not written again until the file rolls, so a failure repeated on every resend cannot push out
    the lines that explain it."""

    NAME = re.compile(re.escape(LOG_FILE_PREFIX) + r"-(\d{8})(?:_(\d{3,}))?\.log$")

    def __init__(self, folder, max_bytes, keep):
        super().__init__()
        self.folder, self.max_bytes, self.keep = os.path.abspath(folder), max_bytes, keep
        self._stream, self._day, self._seq, self._size, self._seen = None, None, 0, 0, set()
        os.makedirs(self.folder, exist_ok=True)
        self._open_day(time.strftime("%Y%m%d"))  # an unusable folder fails here, not on the first line

    def emit(self, record):
        try:
            line = (self.format(record) + os.linesep).encode("utf-8", "backslashreplace")
            day = time.strftime("%Y%m%d", time.localtime(record.created))
            if day != self._day:
                self._open_day(day)
            elif self._size and self._size + len(line) > self.max_bytes:
                self._open_file(day, self._seq + 1)
            if record.levelno >= logging.WARNING:
                seen = (record.levelno, record.getMessage())
                if seen in self._seen:
                    return
                self._seen.add(seen)
            self._stream.write(line)
            self._stream.flush()
            self._size += len(line)
        except Exception:
            self.handleError(record)

    def close(self):
        self.acquire()
        try:
            if self._stream:
                self._stream.close()
                self._stream = None
        finally:
            self.release()
        super().close()

    def _files(self):
        found = []
        for name in os.listdir(self.folder):
            m = self.NAME.fullmatch(name)
            if m:
                found.append(((m.group(1), int(m.group(2) or 0)), name))
        return sorted(found)

    def _path(self, day, seq):
        return os.path.join(self.folder, f"{LOG_FILE_PREFIX}-{day}{f'_{seq:03d}' if seq else ''}.log")

    def _open_day(self, day):
        """Go on with the day's newest file while it has room (a restart), else start the next one."""
        seqs = [key[1] for key, _ in self._files() if key[0] == day]
        seq = max(seqs) if seqs else 0
        path = self._path(day, seq)
        if os.path.exists(path) and os.path.getsize(path) >= self.max_bytes:
            seq += 1
        self._open_file(day, seq)

    def _open_file(self, day, seq):
        path = self._path(day, seq)
        stream = open(path, "ab")
        if self._stream:
            self._stream.close()
        self._stream, self._day, self._seq, self._size, self._seen = stream, day, seq, os.path.getsize(path), set()
        for _, name in self._files()[:-self.keep]:
            try:
                os.remove(os.path.join(self.folder, name))
            except OSError:
                pass


def setup_logging(level, log_path, log_files, log_file_mb, base_directory):
    """Log to the files in log_path, or in the default folder when log_path cannot be used, and to the
    console when it is a terminal (or when no folder can be used). Returns the folder used (None for
    none) and warnings to log."""
    default = os.path.join(base_directory, LOG_DIRECTORY)
    folders = [log_path] if log_path and os.path.abspath(log_path) != os.path.abspath(default) else []
    folders.append(default)
    handler, warnings = None, []
    for folder in folders:
        try:
            handler = RelayLogFile(folder, log_file_mb * 1024 * 1024, log_files)
            break
        except (OSError, ValueError) as e:  # ValueError: a character no file name may hold
            if folder != default:
                warnings.append(f"LogPath {folder!r} cannot be used ({e}). Logging to {default}")
            else:
                warnings.append(f"the log folder {default} cannot be used ({e}). Logging to the console only")
    handlers = [handler] if handler else []
    if handler is None or (sys.stderr is not None and sys.stderr.isatty()):
        handlers.append(logging.StreamHandler())
    logging.basicConfig(level=level, format=LOG_FORMAT, handlers=handlers, force=True)
    return (handler.folder if handler else None), warnings


# ----------------------------------------------------------------- entry point
def load_configuration(argv=None, env=None):
    """The settings, the warnings about defaults used, and the config file read (None for none)."""
    parser = argparse.ArgumentParser(
        description="Forwards S3 event notifications from on-premises storage to MDSS event-based "
                    "real-time processing.")
    parser.add_argument("--config", metavar="PATH",
                        help=f"config file (default: {CONFIG_FILE_NAME} next to this script, if it exists)")
    args = parser.parse_args(argv)
    path = args.config or default_config_path()
    if args.config or os.path.isfile(path):  # a file named with --config must exist
        values, warnings = read_config_file(path)
        settings, more = load_settings(values, env)
        return settings, warnings + more, os.path.abspath(path)
    try:
        settings, warnings = load_settings({}, env)
    except ConfigError as e:
        raise ConfigError(f"{e} (no config file at {os.path.abspath(path)}, and the {ENV_PREFIX}* environment "
                          f"variables do not set these; copy config.example.ini to config.ini, or pass --config)")
    return settings, warnings, None


def main(argv=None):
    # Object names can be in any script: keep them readable on a console that uses a legacy code page.
    if sys.stderr is not None and hasattr(sys.stderr, "reconfigure"):
        sys.stderr.reconfigure(encoding="utf-8", errors="backslashreplace")
    base = script_directory()
    try:
        settings, warnings, config_path = load_configuration(argv)
    except ConfigError as e:
        # A relay started as a task or service has no console: say why it stops in the default log.
        setup_logging(logging.INFO, None, DEFAULT_LOG_FILES, DEFAULT_LOG_FILE_MB, base)
        log.error("configuration error, the relay cannot start: %s", e)
        return 1
    folder, log_warnings = setup_logging(settings.log_level, settings.log_path, settings.log_files,
                                         settings.log_file_mb, base)
    for warning in log_warnings + warnings:
        log.warning("%s", warning)
    log.info("settings from %s", config_path or f"{ENV_PREFIX}* environment variables only (no config file)")
    log.info("%s", describe(settings, folder))

    client = MdssClient(settings, os.path.join(base, STATE_DIRECTORY, HTTPS_MARKER))
    catalog = UnitCatalog(client, settings.account_ids)
    if not catalog.load():
        log.warning("notifications are answered 503 until the unit list loads")
    relay = Relay(client, catalog, settings.decode_keys)
    try:
        server = RelayServer((settings.listen_host, settings.listen_port), relay)
    except OSError as e:
        log.error("cannot listen on %s:%d: %s", settings.listen_host, settings.listen_port, e)
        return 1

    stop = threading.Event()
    threading.Thread(target=catalog.refresh_forever, args=(stop, settings.sync_interval),
                     name="unit-refresh", daemon=True).start()
    signal.signal(signal.SIGTERM, lambda *_: threading.Thread(target=server.shutdown, daemon=True).start())

    log.info("listening on %s:%d", settings.listen_host, settings.listen_port)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        stop.set()
        server.server_close()
        log.info("stopped")
    return 0


if __name__ == "__main__":
    sys.exit(main())
