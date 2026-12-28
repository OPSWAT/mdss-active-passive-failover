#!/usr/bin/env python3
"""
MDSS active-passive failover monitor.

Checks the active MDSS instance and, after a number of failed checks in a row, starts
Real-Time Processing (Polling) on the passive instance for every configured storage unit.
All settings are environment variables with the PASSIVE_MODE_ prefix, see README.md.
"""

import os
import re
import ssl
import sys
import time
import logging
import requests
import urllib3

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s',
    datefmt='%Y-%m-%d %H:%M:%S'
)
logger = logging.getLogger(__name__)

PREFIX = 'PASSIVE_MODE_'
NUMBERED_SETTING = re.compile(r'^PASSIVE_MODE_(STORAGE_ID|WORKFLOW_ID|SCAN_NAME|PRIORITY)_(\d+)$')
# Characters MDSS does not accept in a scan name.
SCAN_NAME_REJECTED = set('@#$%&*"\';:.|,{}?+=><`~^[]!\\')
FALSE_VALUES = ('false', '0', 'no', 'off')
# MDSS answers a scan start with this key when Real-Time Processing already runs for the
# storage unit, for example since an earlier outage.
ALREADY_RUNNING = 'REST_API_MSG_CANNOT_RECONFIGURE_RUNNING_RTP_SCAN'


def fail(message):
    """Log a configuration error and stop."""
    logger.error(message)
    sys.exit(1)


def load_units(env=None):
    """Build the list of storage units from the environment.

    PASSIVE_MODE_STORAGE_ID (no number) is a unit, as in earlier versions of this script.
    Every PASSIVE_MODE_STORAGE_ID_<n> is unit n; its workflow ID, scan name and priority
    come from the settings with the same number, or else from the ones without a number.
    """
    env = os.environ if env is None else env

    # Numbered settings by (name, unit number): _2 and _02 are the same unit for every setting.
    numbered = {}
    for key in sorted(env):
        m = NUMBERED_SETTING.match(key)
        if not m or not env[key]:
            continue
        slot = (m.group(1), int(m.group(2)))
        if slot in numbered:
            fail(f"Unit {slot[1]}: {PREFIX}{slot[0]} is set twice, as {numbered[slot]} and {key}")
        numbered[slot] = key

    unit_numbers = sorted(n for (name, n) in numbered if name == 'STORAGE_ID')
    for (name, n), key in sorted(numbered.items(), key=lambda item: (item[0][1], item[0][0])):
        if n not in unit_numbers:
            logger.warning(f"{key} is ignored: unit {n} has no {PREFIX}STORAGE_ID_{n}")

    labels = ['default'] if env.get(PREFIX + 'STORAGE_ID') else []
    labels += unit_numbers
    if not labels:
        fail(f"No storage unit configured: set {PREFIX}STORAGE_ID or {PREFIX}STORAGE_ID_1")

    def setting(name, label):
        """The unit's own setting, or else the one without a number."""
        own = numbered.get((name, label)) if label != 'default' else None
        return env.get(own) if own else env.get(PREFIX + name)

    units = []
    for label in labels:
        storage_key = PREFIX + 'STORAGE_ID' if label == 'default' else numbered[('STORAGE_ID', label)]
        unit = {'label': str(label), 'storage_id': env[storage_key], 'started': False}
        # MDSS keeps one Real-Time Processing scan per storage unit: a second entry for the
        # same storage unit would replace the first one's workflow and priority.
        for other in units:
            if other['storage_id'] == unit['storage_id']:
                fail(f"Units {other['label']} and {label} have the same storage unit ID "
                     f"({unit['storage_id']}): configure each storage unit once")
        for field, name in (('workflow_id', 'WORKFLOW_ID'), ('scan_name', 'SCAN_NAME')):
            unit[field] = setting(name, label)
            if not unit[field]:
                wanted = PREFIX + name if label == 'default' else f"{PREFIX}{name}_{label} or {PREFIX}{name}"
                fail(f"Unit {label}: missing {wanted}")
        priority = setting('PRIORITY', label) or '2'
        if priority not in ('0', '1', '2'):
            fail(f"Unit {label}: priority must be 0, 1 or 2, not '{priority}'")
        unit['priority'] = int(priority)
        rejected = sorted(set(unit['scan_name']) & SCAN_NAME_REJECTED)
        if rejected:
            logger.warning(f"Unit {label}: scan name '{unit['scan_name']}' contains characters "
                           f"MDSS does not accept ({' '.join(rejected)}); the scan will not start")
        units.append(unit)

    # A configuration with only the setting without a number logs as earlier versions did.
    single_default = len(units) == 1 and units[0]['label'] == 'default'
    for unit in units:
        unit['tag'] = '' if single_default else f"Unit {unit['label']} ({unit['scan_name']}): "
    return units


def is_certificate_error(error):
    """True only when the certificate or its host name failed verification.

    Other TLS failures (a peer that closes the handshake, a protocol alert) are connection
    failures like any other: the instance is treated as unreachable.
    """
    seen = set()
    stack = [error]
    while stack:
        e = stack.pop()
        if id(e) in seen or not isinstance(e, BaseException):
            continue
        seen.add(id(e))
        # By name as well: older urllib3 versions check the host name themselves and raise
        # their own CertificateError class for a mismatch.
        if isinstance(e, ssl.SSLCertVerificationError) or type(e).__name__ == 'CertificateError':
            return True
        stack += [e.__cause__, e.__context__, getattr(e, 'reason', None)]
        stack += [a for a in getattr(e, 'args', ()) if isinstance(a, BaseException)]
    return False


class ActivePassiveMonitor:
    def __init__(self):
        """Initialize the monitor with environment variables."""
        # Spaces around a value are dropped: `requests` ignores them in a URL, so the scheme
        # checked below must be the one the request really uses.
        def required(name):
            return (os.getenv(name) or '').strip()

        self.active_url = required('PASSIVE_MODE_ACTIVE_URL')
        self.active_port = required('PASSIVE_MODE_ACTIVE_PORT')
        self.passive_url = required('PASSIVE_MODE_PASSIVE_URL')
        self.passive_port = required('PASSIVE_MODE_PASSIVE_PORT')
        self.api_key = required('PASSIVE_MODE_API_KEY')
        self.check_interval = int(os.getenv('PASSIVE_MODE_CHECK_INTERVAL', '60'))
        self.timeout = int(os.getenv('PASSIVE_MODE_TIMEOUT', '10'))
        self.failure_threshold = int(os.getenv('PASSIVE_MODE_FAILURE_THRESHOLD', '3'))

        # State tracking
        self.consecutive_failures = 0

        # Validate required environment variables
        required_vars = [
            'PASSIVE_MODE_ACTIVE_URL', 'PASSIVE_MODE_ACTIVE_PORT',
            'PASSIVE_MODE_PASSIVE_URL', 'PASSIVE_MODE_PASSIVE_PORT',
            'PASSIVE_MODE_API_KEY'
        ]
        missing_vars = [var for var in required_vars if not required(var)]
        if missing_vars:
            fail(f"Missing required environment variables: {', '.join(missing_vars)}")

        self.units = load_units()
        self.verify = self.load_tls_settings()

        self.active_instance_url = f"{self.active_url}:{self.active_port}"
        # A redirect from an HTTPS health route could lead to plain HTTP, where the answer is
        # no longer protected by the certificate check: over HTTPS the answer must come from
        # the configured address itself.
        self.follow_health_redirects = not self.active_url.lower().startswith('https://')
        self.passive_instance_url = f"{self.passive_url}:{self.passive_port}"
        self.version_fallback_logged = False

        logger.info(f"Monitoring active instance: {self.active_instance_url}")
        logger.info(f"Passive instance: {self.passive_instance_url}")
        logger.info(f"Check interval: {self.check_interval} seconds")
        logger.info(f"Failure threshold: {self.failure_threshold} consecutive failures")
        if len(self.units) > 1 or self.units[0]['tag']:
            logger.info(f"Storage units: {len(self.units)}")
            for unit in self.units:
                logger.info(f"{unit['tag']}storage unit {unit['storage_id']}, workflow "
                            f"{unit['workflow_id']}, priority {unit['priority']}")

    def load_tls_settings(self):
        """What `requests` gets as `verify`: True (system CAs), a CA file, or False (no check)."""
        ca_file = os.getenv('PASSIVE_MODE_CA_FILE')
        check = os.getenv('PASSIVE_MODE_TLS_VERIFY', 'true').strip().lower() not in FALSE_VALUES
        if not check:
            # Asked for explicitly, for test setups only: say so at every start.
            urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)
            logger.warning("PASSIVE_MODE_TLS_VERIFY is off: HTTPS certificates are NOT checked. "
                           "Anyone on the network path can read the API key or answer the "
                           "health check. Use PASSIVE_MODE_CA_FILE instead.")
            return False
        if ca_file:
            if not os.path.isfile(ca_file):
                fail(f"PASSIVE_MODE_CA_FILE: no such file: {ca_file}")
            try:  # an empty, broken or unreadable file would only show up as failed requests
                ssl.create_default_context(cafile=ca_file)
            except (ssl.SSLError, OSError) as e:
                fail(f"PASSIVE_MODE_CA_FILE: {ca_file} cannot be used as a certificate file "
                     f"(PEM format expected): {e}")
            logger.info(f"HTTPS certificates are checked against {ca_file}")
            return ca_file
        return True

    def certificate_help(self, name, error):
        return (f"The certificate of the {name} instance failed the check: {error}. "
                f"Set PASSIVE_MODE_CA_FILE to the certificate (or CA) that issued it, and use "
                f"a host name the certificate is valid for.")

    def redirect_help(self, response):
        return (f"The passive instance answered with a redirect ({response.status_code} to "
                f"{response.headers.get('Location', 'an unnamed location')}). Redirects are not "
                f"followed for requests that carry the API key: set PASSIVE_MODE_PASSIVE_URL "
                f"and PASSIVE_MODE_PASSIVE_PORT to the final address.")

    def check_at_start(self):
        """Find configuration mistakes before an outage does.

        Stops when an instance's certificate fails the check. Logs an error for every unit
        whose storage unit or workflow the passive instance does not have; the other units
        stay protected. An instance that cannot be reached is not an error here.
        """
        try:
            requests.get(f"{self.active_instance_url}/api/health", timeout=self.timeout,
                         verify=self.verify, allow_redirects=self.follow_health_redirects)
        except (requests.exceptions.RequestException, OSError) as e:
            if is_certificate_error(e):
                fail(self.certificate_help('active', e))
            logger.warning(f"Active instance not reachable for the start-up check: {e}")

        headers = {'ApiKey': self.api_key}
        for unit in self.units:
            for kind, path in (('storage unit', f"/api/storage/{unit['storage_id']}"),
                               ('workflow', f"/api/workflow/{unit['workflow_id']}")):
                try:
                    # No redirects on a request that carries the API key: `requests` would
                    # send the header on to the new location, another host or plain HTTP included.
                    response = requests.get(self.passive_instance_url + path, headers=headers,
                                            timeout=self.timeout, verify=self.verify,
                                            allow_redirects=False)
                except (requests.exceptions.RequestException, OSError) as e:
                    if is_certificate_error(e):
                        fail(self.certificate_help('passive', e) + " No API key was sent.")
                    logger.warning(f"Passive instance not reachable for the start-up check: {e}")
                    return
                if 300 <= response.status_code < 400:
                    logger.error(self.redirect_help(response))
                    return
                if response.status_code == 401:
                    logger.error("The passive instance refused the API key for the start-up "
                                 "check (401): use the key of a user on the passive instance")
                    return
                if response.status_code == 403:
                    logger.error(f"Unit {unit['label']} ({unit['scan_name']}): the API key may "
                                 f"not read the {kind} on the passive instance (403). The key's "
                                 f"user needs read access to workflows, write access to scans, "
                                 f"and read and write access to each storage unit")
                    continue
                if response.status_code != 200:
                    logger.error(f"Unit {unit['label']} ({unit['scan_name']}): {kind} not found "
                                 f"or not readable on the passive instance "
                                 f"({response.status_code})")

    def check_active_instance_health(self) -> bool:
        """Check if the active instance answers its health route."""
        try:
            health_url = f"{self.active_instance_url}/api/health"
            response = requests.get(
                health_url,
                timeout=self.timeout,
                verify=self.verify,
                allow_redirects=self.follow_health_redirects
            )

            logger.info(f"Health check response: {response.status_code} - {response.text[:200]}")

            if 300 <= response.status_code < 400:
                logger.warning(f"Active instance health check failed: redirect "
                               f"({response.status_code} to {response.headers.get('Location', 'an unnamed location')}) "
                               f"is not followed over HTTPS; set PASSIVE_MODE_ACTIVE_URL and "
                               f"PASSIVE_MODE_ACTIVE_PORT to the final address")
                return False

            if response.status_code == 200:
                logger.debug(f"Active instance health check passed: {response.status_code}")
                return True
            elif response.status_code == 401:
                # MDSS before 4.6.0 asks for an API key on /api/health, so a healthy instance
                # answers 401 there. Its /api/version needs no key: ask that instead.
                return self.check_active_instance_version()
            else:
                logger.warning(f"Active instance health check failed: {response.status_code}")
                return False

        except (requests.exceptions.RequestException, OSError) as e:
            # OSError: the CA file was removed or became unreadable while the script runs.
            if is_certificate_error(e):
                # Counted as a failed check: an answer that cannot be trusted is no answer.
                logger.error(self.certificate_help('active', e))
            else:
                logger.warning(f"Active instance health check failed: {e}")
            return False

    def check_active_instance_version(self) -> bool:
        """Check an active instance whose health route asks for an API key (401).

        Raises what `requests` raises: the caller handles it as for the health route.
        """
        response = requests.get(
            f"{self.active_instance_url}/api/version",
            timeout=self.timeout,
            verify=self.verify,
            allow_redirects=self.follow_health_redirects
        )
        if response.status_code == 200:
            if not self.version_fallback_logged:
                logger.info("The active instance asks for an API key on /api/health (401), as "
                            "MDSS before 4.6.0 does: /api/version is used for its checks")
                self.version_fallback_logged = True
            return True
        logger.warning(f"Active instance health check failed: /api/health answered 401 and "
                       f"/api/version answered {response.status_code}")
        return False

    def trigger_passive_scan(self, unit) -> bool:
        """Start Real-Time Processing for one storage unit on the passive instance."""
        tag = unit['tag']
        try:
            scan_url = f"{self.passive_instance_url}/api/scan/start"

            payload = {
                "name": unit['scan_name'],
                "workflowId": unit['workflow_id'],
                "storageIds": [unit['storage_id']],
                "priority": unit['priority'],
                "scanConfigDto": {
                    "realTimeScanConfig": {
                        "isEnabled": True,
                        "handlingType": 0
                    }
                }
            }

            headers = {
                'ApiKey': self.api_key,
                'Connection': 'keep-alive',
                'Content-Type': 'application/json'
            }

            # The certificate is checked while the connection is set up, before the request
            # and its ApiKey header are written.
            response = requests.post(
                scan_url,
                headers=headers,
                json=payload,
                timeout=self.timeout,
                verify=self.verify,
                allow_redirects=False
            )

            if 300 <= response.status_code < 400:
                logger.error(f"{tag}{self.redirect_help(response)}")
                return False

            if response.status_code in [200, 201]:
                logger.info(f"{tag}Successfully triggered scan on passive instance: {response.status_code}")
                return True
            elif response.status_code == 400 and ALREADY_RUNNING in response.text:
                logger.warning(f"{tag}Real-Time Processing already runs for this storage unit on "
                               f"the passive instance; it is left as it is, with the workflow "
                               f"and priority it was started with")
                return True
            else:
                logger.error(f"{tag}Failed to trigger scan on passive instance: {response.status_code} - {response.text}")
                return False

        except (requests.exceptions.RequestException, OSError) as e:
            if is_certificate_error(e):
                logger.error(f"{tag}{self.certificate_help('passive', e)} No API key was sent.")
            else:
                logger.error(f"{tag}Failed to trigger scan on passive instance: {e}")
            return False

    def start_pending_units(self):
        """Start every unit that is not running yet, each with its own request."""
        for unit in self.units:
            if unit['started']:
                continue
            if unit.get('attempts'):
                logger.warning(f"{unit['tag']}Retrying the scan start on the passive instance "
                               f"(attempt {unit['attempts'] + 1})")
            unit['attempts'] = unit.get('attempts', 0) + 1
            if self.trigger_passive_scan(unit):
                logger.info(f"{unit['tag']}Passive scan triggered successfully")
                unit['started'] = True
            else:
                logger.error(f"{unit['tag']}Failed to trigger passive scan")

    def rearm_units(self):
        for unit in self.units:
            unit['started'] = False
            unit['attempts'] = 0

    def run(self):
        """Main monitoring loop."""
        self.check_at_start()
        logger.info("Starting active-passive monitoring...")

        while True:
            try:
                if self.check_active_instance_health():
                    # Active instance is healthy
                    if self.consecutive_failures > 0:
                        logger.info(f"Active instance recovered after {self.consecutive_failures} failed checks")

                    # Reset counters and re-arm the system
                    self.consecutive_failures = 0
                    if any(unit['started'] or unit.get('attempts') for unit in self.units):
                        logger.info("Re-arming passive scan trigger - active instance is healthy")
                        self.rearm_units()

                    logger.debug("Active instance is healthy")
                else:
                    # Active instance failed
                    self.consecutive_failures += 1
                    logger.warning(f"Active instance check failed ({self.consecutive_failures}/{self.failure_threshold})")

                    # Each unit is started once when the threshold is reached; a unit whose
                    # start failed is tried again at every check, the others are left alone.
                    if self.consecutive_failures >= self.failure_threshold and \
                            not all(unit['started'] for unit in self.units):
                        if self.consecutive_failures == self.failure_threshold:
                            logger.warning(f"Failure threshold reached ({self.failure_threshold}), triggering scan on passive instance...")
                        self.start_pending_units()

                time.sleep(self.check_interval)

            except KeyboardInterrupt:
                logger.info("Monitoring stopped by user")
                break
            except Exception as e:
                logger.error(f"Unexpected error in monitoring loop: {e}")
                time.sleep(self.check_interval)


def main():
    """Main function."""
    monitor = ActivePassiveMonitor()
    monitor.run()


if __name__ == "__main__":
    main()
