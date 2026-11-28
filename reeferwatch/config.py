"""Runtime configuration, secret loading and log redaction.

Connection details are never stored in the repository. They come from
environment variables, or from a KEY=VALUE file named by RW_ENV_FILE that is
read at start-up. Values that look like connection details are registered for
redaction, so they never reach logs or tracebacks.
"""

from __future__ import annotations

import logging
import os
import re
import sys
import traceback

SENSITIVE = re.compile(r"PASS|SECRET|TOKEN|KEY|USER|SASL|BOOTSTRAP|BROKER|URL|CERT|CA_", re.I)
_secrets: set[str] = set()

# Topic short names; the full name is "<prefix>.<short name>".
TOPIC_NAMES = ["rw.raw", "rw.gps", "rw.reefer", "rw.can", "rw.gps.zoned",
               "rw.alerts.temp", "rw.alerts.door", "rw.fused", "rw.decisions"]

# Names under which a platform may hand a deployed app its Kafka settings.
ALIASES = {
    "RW_KAFKA_BOOTSTRAP": ["KAFKA_BOOTSTRAP_SERVERS", "KAFKA_BOOTSTRAP_SERVER", "KAFKA_BROKERS",
                           "KAFKA_BROKER", "BOOTSTRAP_SERVERS", "KAFKA_BOOTSTRAP"],
    "RW_KAFKA_USERNAME": ["KAFKA_USERNAME", "KAFKA_SASL_USERNAME", "SASL_USERNAME", "KAFKA_USER"],
    "RW_KAFKA_PASSWORD": ["KAFKA_PASSWORD", "KAFKA_SASL_PASSWORD", "SASL_PASSWORD"],
    "RW_KAFKA_SASL_MECHANISM": ["KAFKA_SASL_MECHANISM", "SASL_MECHANISM"],
    "RW_KAFKA_SECURITY_PROTOCOL": ["KAFKA_SECURITY_PROTOCOL", "SECURITY_PROTOCOL"],
    "RW_KAFKA_CA_FILE": ["KAFKA_CA_FILE", "KAFKA_SSL_CA_LOCATION", "SSL_CA_LOCATION"],
    "RW_INPUT_TOPICS": ["INPUT_TOPIC", "INPUT_TOPICS", "KAFKA_INPUT_TOPIC", "SOURCE_TOPIC"],
    "RW_OUTPUT_TOPIC": ["OUTPUT_TOPIC", "KAFKA_OUTPUT_TOPIC", "SINK_TOPIC", "PUBLISH_TOPIC"],
    "RW_KAFKA_GROUP": ["KAFKA_CONSUMER_GROUP", "CONSUMER_GROUP", "KAFKA_GROUP_ID", "GROUP_ID"],
}


def register_secret(value: str) -> None:
    if value and len(value) >= 4:
        _secrets.add(value)


def redact(text: str) -> str:
    for value in sorted(_secrets, key=len, reverse=True):
        text = text.replace(value, "***")
    return text


def load_env_file(path: str | None = None) -> bool:
    """Load KEY=VALUE lines into the environment without overriding existing variables.

    Returns True if a file was read. The file's contents are never logged.
    """
    path = path or os.environ.get("RW_ENV_FILE", "")
    if not path or not os.path.isfile(path):
        return False
    with open(path, encoding="utf-8-sig") as fh:
        for line in fh:
            line = line.strip()
            if not line or line.startswith("#") or "=" not in line:
                continue
            key, _, value = line.partition("=")
            key = key.strip()
            value = value.strip().strip('"').strip("'")
            if key and value:
                os.environ.setdefault(key, value)
    return True


def get(name: str, default: str = "") -> str:
    """Read a setting, falling back to the alias names in ALIASES."""
    for key in [name] + ALIASES.get(name, []):
        value = os.environ.get(key, "").strip()
        if value:
            return value
    return default


def get_float(name: str, default: float) -> float:
    raw = get(name)
    return float(raw) if raw else default


def register_env_secrets() -> None:
    for key, value in os.environ.items():
        if SENSITIVE.search(key) and (key.startswith("RW_") or "KAFKA" in key.upper() or "SASL" in key.upper()):
            register_secret(value)


def topic(short: str) -> str:
    """Full topic name: an explicit override, or the team prefix plus the short name."""
    override = os.environ.get("RW_TOPIC_" + short.replace("rw.", "").replace(".", "_").upper(), "").strip()
    if override:
        return override
    return _join(get("RW_PREFIX"), short)


def topics() -> dict[str, str]:
    return {short: topic(short) for short in TOPIC_NAMES}


def group(role: str) -> str:
    explicit = get("RW_KAFKA_GROUP")
    if explicit:
        return explicit
    return _join(get("RW_PREFIX"), f"rw.{role}")


def _join(prefix: str, name: str) -> str:
    """Prefix a name. A prefix ending in '_' or '-' (Condense's Kafka ACL style,
    e.g. 'mnc_') uses that character throughout: 'mnc_' + 'rw.raw' -> 'mnc_rw_raw'.
    Otherwise a dot joins them: 'mnc' + 'rw.raw' -> 'mnc.rw.raw'."""
    prefix = prefix.strip()
    if not prefix:
        return name
    if prefix[-1] in "_-":
        return prefix + name.replace(".", prefix[-1])
    return f"{prefix.strip('.')}.{name}"


class _RedactFilter(logging.Filter):
    def filter(self, record: logging.LogRecord) -> bool:
        record.msg = redact(record.getMessage())
        record.args = ()
        if record.exc_info:
            record.exc_text = redact("".join(traceback.format_exception(*record.exc_info)))
            record.exc_info = None
        return True


def setup_logging() -> None:
    register_env_secrets()
    handler = logging.StreamHandler(sys.stdout)
    handler.setFormatter(logging.Formatter("%(asctime)s %(levelname)s %(name)s: %(message)s"))
    handler.addFilter(_RedactFilter())
    root = logging.getLogger()
    root.handlers[:] = [handler]
    root.setLevel(get("RW_LOG_LEVEL", "INFO").upper())
    logging.getLogger("kafka").setLevel(logging.WARNING)

    def hook(exc_type, exc, tb):
        sys.stderr.write(redact("".join(traceback.format_exception(exc_type, exc, tb))))

    sys.excepthook = hook


def describe_env() -> str:
    """Names (never values) of environment variables that look pipeline related.

    Logged once at start-up so it is easy to see what a platform injects.
    """
    pat = re.compile(r"KAFKA|TOPIC|SASL|BROKER|BOOTSTRAP|GROUP|^RW_|^ROLE$", re.I)
    return ", ".join(sorted(k for k in os.environ if pat.search(k))) or "(none)"
