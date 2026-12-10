"""Stream the SPAN panel's eBus MQTT property changes, with an optional TigerData upload helper."""

import argparse
from datetime import datetime, timezone
import getpass
import importlib.machinery
import importlib.util
import ipaddress
import math
from pathlib import Path
import queue
import sys
import threading
import time

import paho.mqtt.client as mqtt


from config.secrets import (
    HOP_PASSPHRASE,
    PANEL_SERIAL,
    MQTT_HOST,
    MQTT_USERNAME,
    MQTT_PASSWORD,
    MQTT_CA_FILE,
    TIGERDATA_URL,
    TIGERDATA_USERNAME,
    TIGERDATA_PASSWORD,
    TIGERDATA_TABLE,
    TOPIC_FILTER,
    UPLOAD_INTERVAL,
    UPLOAD_MAX_BATCH,
    UPLOAD_MAX_PENDING,
)

def load_span_auth():
    """Import scripts/span-auth, which has no .py extension, as a module."""
    path = Path(__file__).resolve().parent / "scripts" / "span-auth"
    loader = importlib.machinery.SourceFileLoader("span_auth_script", str(path))
    spec = importlib.util.spec_from_loader(loader.name, loader)
    module = importlib.util.module_from_spec(spec)
    loader.exec_module(module)
    return module


def discover_and_register(passphrase, serial="", timeout=3.0):
    """Discover one panel and register, returning (host, port, username, password, ca_file)."""
    auth = load_span_auth()
    panels = auth.discover_panels(timeout=math.ceil(timeout))
    if serial:
        panels = [panel for panel in panels if panel.get("serial_number", "").lower() == serial.lower()]
    if not panels:
        raise RuntimeError("no matching SPAN panel found through mDNS")
    if len(panels) != 1:
        raise RuntimeError("multiple panels found; set PANEL_SERIAL or use --serial to select one")
    panel = panels[0]
    panel_serial = panel.get("serial_number", "").lower()
    if not panel_serial:
        raise RuntimeError("discovered panel has no serial number")

    # Keep only valid IP addresses and prefer IPv4.
    addresses = []
    for address in panel.get("addresses", []):
        try:
            addresses.append(ipaddress.ip_address(address))
        except ValueError:
            continue
    if not addresses:
        raise RuntimeError(f"discovered panel {panel_serial} has no usable IP address")
    address = str(next((ip for ip in addresses if ip.version == 4), addresses[0]))
    http_host = f"[{address}]" if ":" in address else address  # IPv6 needs brackets in URLs
    registration = auth.register_with_panel(http_host, passphrase, serial=panel_serial)
    if not registration:
        raise RuntimeError(f"registration failed for panel {panel_serial}")
    if not isinstance(registration, dict):
        raise RuntimeError("registration response is not a JSON object")

    # Validate the response so credentials are never used for a different panel.
    registered_serial = registration.get("serialNumber")
    if not isinstance(registered_serial, str) or registered_serial.lower() != panel_serial:
        raise RuntimeError("registration response serial does not match the discovered panel")
    password = registration.get("ebusBrokerPassword")
    if not isinstance(password, str) or not password:
        raise RuntimeError("registration response does not contain an MQTT broker password")
    username = registration.get("ebusBrokerUsername") or panel_serial
    if not isinstance(username, str) or username.lower() != panel_serial:
        raise RuntimeError("MQTT broker username does not match the discovered panel serial")
    broker_host = registration.get("ebusBrokerHost") or address
    if not isinstance(broker_host, str):
        raise RuntimeError("invalid MQTT broker host in registration response")
    # Use the IP when the broker host is just the panel's mDNS name, which may not resolve.
    if broker_host.rstrip(".").lower() == panel.get("hostname", "").rstrip(".").lower():
        broker_host = address
    try:
        broker_port = port_number(str(registration.get("ebusBrokerMqttsPort") or 8883))
    except argparse.ArgumentTypeError as exc:
        raise RuntimeError(f"invalid MQTT port in registration response: {exc}") from exc

    # Imported here because span-auth adds lib/ to sys.path when loaded above.
    from span_auth_utils import ensure_ca_cert

    ca_file = ensure_ca_cert(panel_serial, http_host)
    return broker_host, broker_port, username, password, str(ca_file)


def positive_float(value):
    """argparse type: a positive, finite number."""
    try:
        number = float(value)
    except ValueError as exc:
        raise argparse.ArgumentTypeError("must be a positive number") from exc
    if not 0 < number < float("inf"):
        raise argparse.ArgumentTypeError("must be a positive finite number")
    return number


def port_number(value):
    """argparse type: a TCP port from 1 to 65535."""
    try:
        number = int(value)
    except ValueError as exc:
        raise argparse.ArgumentTypeError("must be a port number") from exc
    if not 1 <= number <= 65535:
        raise argparse.ArgumentTypeError("must be between 1 and 65535")
    return number


def printable(text):
    """Escape control and non-ASCII characters so output cannot alter the terminal."""
    return "".join(
        char if 32 <= ord(char) < 127 else char.encode("unicode_escape").decode("ascii")
        for char in text
    )


def is_property_topic(topic):
    """True for ebus/5/<device>/<node>/<property>, excluding $attributes and /set."""
    parts = topic.split("/")
    return len(parts) == 5 and parts[:2] == ["ebus", "5"] and not any(p.startswith("$") for p in parts[2:])


def update_latest(latest, topic, payload, received):
    """Record a value; return True if it is new or changed."""
    entry = latest.get(topic)
    if entry is None or entry["value"] != payload:
        latest[topic] = {"value": payload, "changed": received, "seen": received}
        return True
    entry["seen"] = received
    return False


def upload_worker(rows, stop):
    """Background thread: batch queued rows into TigerData until `stop` is set.

    Failed batches stay pending and are retried on the next cycle. If the
    database stays down, the oldest rows are dropped past UPLOAD_MAX_PENDING.
    """
    pending = []
    while True:
        stopping = stop.wait(UPLOAD_INTERVAL)  # True once stop is set; one last pass then runs
        while True:
            try:
                pending.append(rows.get_nowait())
            except queue.Empty:
                break
        if len(pending) > UPLOAD_MAX_PENDING:
            print(f"Warning: dropping {len(pending) - UPLOAD_MAX_PENDING} unsent rows", file=sys.stderr)
            del pending[:len(pending) - UPLOAD_MAX_PENDING]
        while pending:
            batch = pending[:UPLOAD_MAX_BATCH]
            try:
                send_to_tigerdata(batch)
            except Exception as exc:
                print(f"Warning: TigerData upload failed, will retry: {exc}", file=sys.stderr)
                break
            del pending[:len(batch)]
        if stopping:
            if pending:
                print(f"Warning: {len(pending)} rows were not uploaded", file=sys.stderr)
            return


def send_to_tigerdata(rows):
    """Insert (timestamp, topic, value) rows into the TigerData table in one transaction.

    Uses the TIGERDATA_* globals. The table must already exist with columns
    time, topic and value (double precision). A failure writes nothing, so the batch can be retried.
    """
    # Imported lazily so the MQTT stream works without psycopg installed.
    import psycopg
    from psycopg import sql

    rows = list(rows)
    if not rows:
        return 0
    if not (TIGERDATA_URL and TIGERDATA_TABLE):
        raise ValueError("set TIGERDATA_URL and TIGERDATA_TABLE")

    # sql.Identifier quotes the table name safely; values are sent as parameters.
    query = sql.SQL("INSERT INTO {} (time, topic, value) VALUES (%s, %s, %s)").format(
        sql.Identifier(*TIGERDATA_TABLE.split(".")))
    # Leaving the `with` block commits on success and rolls back on error.
    with psycopg.connect(
        TIGERDATA_URL,
        user=TIGERDATA_USERNAME or None,
        password=TIGERDATA_PASSWORD or None,
        sslmode="require",
    ) as conn:
        with conn.cursor() as cur:
            cur.executemany(query, rows)
    return len(rows)


def stream_messages(host, port, username, password, ca_file, timeout, duration=None, emit=print, latest=None):
    """Subscribe to every eBus topic and emit each new or changed property value.

    The newest value per topic is kept in `latest` (topic -> value, changed, seen) and returned.
    """
    if latest is None:
        latest = {}
    errors = []  # callbacks record failures here; the main loop raises them
    client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2)
    client.username_pw_set(username.lower(), password)
    client.tls_set(ca_certs=ca_file)  # certificate and hostname verification stay on
    client.connect_timeout = timeout

    def on_connect(client, userdata, flags, reason_code, properties):
        if reason_code.is_failure:
            errors.append(f"MQTT connection rejected: {reason_code}")
            return
        rc, _ = client.subscribe(TOPIC_FILTER)
        if rc != mqtt.MQTT_ERR_SUCCESS:
            errors.append(f"MQTT subscribe failed: {mqtt.error_string(rc)}")

    def on_subscribe(client, userdata, mid, reason_codes, properties):
        if not reason_codes or any(reason.is_failure for reason in reason_codes):
            errors.append(f"MQTT subscription rejected: {reason_codes}")

    def on_message(client, userdata, message):
        received = datetime.now(timezone.utc)  # the panel sends no timestamps, so use arrival time
        if not is_property_topic(message.topic):
            return
        payload = message.payload.decode("utf-8", errors="backslashreplace")
        if not update_latest(latest, message.topic, payload, received):
            return  # unchanged value
        if rows is not None:
            try:
                rows.put((received, message.topic, float(payload)))  # handed to the upload thread
            except ValueError:
                pass  # non-numeric values are not uploaded
        stamp = received.strftime("%Y-%m-%d %H:%M:%S.%f")[:-3]
        emit(f"{stamp} {printable(message.topic)}: {printable(payload)}")

    client.on_connect = on_connect
    client.on_subscribe = on_subscribe
    client.on_message = on_message

    deadline = None if duration is None else time.monotonic() + duration
    # Database writes run in their own thread so a slow database never blocks MQTT.
    rows = stop_upload = uploader = None
    if TIGERDATA_URL:
        rows = queue.Queue()
        stop_upload = threading.Event()
        uploader = threading.Thread(target=upload_worker, args=(rows, stop_upload), daemon=True)
        uploader.start()
    try:
        rc = client.connect(host, port, keepalive=60)
        if rc != mqtt.MQTT_ERR_SUCCESS:
            raise RuntimeError(f"MQTT connection failed: {mqtt.error_string(rc)}")
        while not errors:
            # Poll in 1-second slices so Ctrl+C, --duration and errors are noticed promptly.
            wait = 1.0
            if deadline is not None:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    return latest
                wait = min(remaining, 1.0)
            rc = client.loop(timeout=wait)
            if rc != mqtt.MQTT_ERR_SUCCESS and not errors:
                raise RuntimeError(f"MQTT connection lost: {mqtt.error_string(rc)}")
        raise RuntimeError(errors[0])
    finally:
        client.disconnect()
        if uploader is not None:
            stop_upload.set()  # the worker makes one last upload attempt, then exits
            uploader.join(timeout=30)


def main(argv=None):
    """Resolve the connection (manual settings or discovery) and stream messages."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--host", default=MQTT_HOST, help="panel MQTT broker hostname or IP address")
    parser.add_argument("--port", type=port_number, help="override MQTT TLS port (manual default: 8883)")
    parser.add_argument("--username", default=MQTT_USERNAME, help="broker username (panel serial number)")
    parser.add_argument("--ca-file", default=MQTT_CA_FILE, help="trusted panel CA certificate in PEM format")
    parser.add_argument("--timeout", type=positive_float, default=10.0, help="MQTT connection timeout in seconds (default: 10)")
    parser.add_argument("--duration", type=positive_float, help="stop after this many seconds (default: run until Ctrl+C)")
    parser.add_argument("--serial", default=PANEL_SERIAL, help="select a panel by serial when discovering")
    parser.add_argument("--discovery-timeout", type=positive_float, default=3.0, help="discovery wait in seconds (default: 3)")
    args = parser.parse_args(argv)

    # Manual settings (all three) skip discovery and registration.
    manual = (args.host, args.username, args.ca_file)
    if any(manual) and not all(manual):
        parser.error("manual MQTT connection requires host, username, and CA file")

    try:
        if all(manual):
            password = MQTT_PASSWORD or getpass.getpass("MQTT broker password: ")
            if not password:
                raise ValueError("MQTT broker password must not be empty")
            connection = (args.host, args.port or 8883, args.username, password, args.ca_file)
        else:
            passphrase = HOP_PASSPHRASE or getpass.getpass("SPAN Home app passphrase: ")
            if not passphrase:
                raise ValueError("SPAN Home app passphrase must not be empty")
            connection = discover_and_register(passphrase, args.serial, args.discovery_timeout)
            if args.port is not None:
                connection = (connection[0], args.port, *connection[2:])
        stream_messages(*connection, args.timeout, args.duration)
    except (OSError, ValueError, RuntimeError, EOFError) as exc:
        print(f"Error: {exc}", file=sys.stderr)
        return 1
    except KeyboardInterrupt:
        print("\nInterrupted.", file=sys.stderr)
        return 130
    return 0


if __name__ == "__main__":
    sys.exit(main())
