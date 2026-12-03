import contextlib
import importlib.util
import io
from pathlib import Path
import sys
from types import SimpleNamespace
import unittest
from unittest.mock import MagicMock, patch

import paho.mqtt.client as mqtt


spec = importlib.util.spec_from_file_location("serial_smoke_test", Path(__file__).resolve().parent.parent / "tests.py")
serial_smoke_test = importlib.util.module_from_spec(spec)
spec.loader.exec_module(serial_smoke_test)


class SerialSmokeTest(unittest.TestCase):
    def setUp(self):
        self.client = MagicMock()
        self.client.connect.return_value = mqtt.MQTT_ERR_SUCCESS
        self.client.subscribe.return_value = (mqtt.MQTT_ERR_SUCCESS, 1)
        self.client.loop.return_value = mqtt.MQTT_ERR_SUCCESS
        self.client_factory = patch.object(serial_smoke_test.mqtt, "Client", return_value=self.client)
        self.client_factory.start()
        self.addCleanup(self.client_factory.stop)

    def read(self, duration=1, emit=None):
        return serial_smoke_test.stream_messages(
            "panel.local", 8883, "AB-1234", "secret", "ca.pem", 5, duration, emit or (lambda line: None))

    def test_prints_messages_as_they_arrive_and_cleans_up(self):
        lines = []
        calls = []

        def deliver(timeout):
            calls.append(timeout)
            if len(calls) == 1:
                self.client.on_connect(self.client, None, None, SimpleNamespace(is_failure=False), None)
                self.client.on_subscribe(self.client, None, 1, [SimpleNamespace(is_failure=False)], None)
                self.client.on_message(self.client, None, SimpleNamespace(
                    topic="ebus/5/ab-1234/info/serial-number", payload=b"ab-1234"))
                self.client.on_message(self.client, None, SimpleNamespace(
                    topic="ebus/5/other/x/y", payload=b"bad\xff\x1b[2J"))
            return mqtt.MQTT_ERR_SUCCESS

        self.client.loop.side_effect = deliver
        clock = iter([0, 0, 0.1, 0.2, 5, 5, 5, 5])
        with patch.object(serial_smoke_test.time, "monotonic", side_effect=lambda: next(clock, 10)):
            self.read(emit=lines.append)
        self.assertEqual(len(lines), 2)
        self.assertRegex(lines[0], r"^\d{4}-\d\d-\d\d \d\d:\d\d:\d\d\.\d{3} ebus/5/ab-1234/info/serial-number: ab-1234$")
        self.assertRegex(lines[1], r"^\S+ \S+ ebus/5/other/x/y: bad\\xff\\x1b\[2J$")
        self.client.username_pw_set.assert_called_once_with("ab-1234", "secret")
        self.client.tls_set.assert_called_once_with(ca_certs="ca.pem")
        self.client.connect.assert_called_once_with("panel.local", 8883, keepalive=60)
        self.client.subscribe.assert_called_once_with("ebus/5/#")
        self.client.disconnect.assert_called_once()

    def test_circuit_names_are_added_to_later_lines(self):
        lines = []
        calls = []

        def deliver(timeout):
            calls.append(timeout)
            if len(calls) == 1:
                for topic, payload in (("ebus/5/circuit-15/meter/active-power", b"12"),
                                       ("ebus/5/circuit-15/info/name", b"Kitchen")):
                    self.client.on_message(self.client, None, SimpleNamespace(topic=topic, payload=payload))
            return mqtt.MQTT_ERR_SUCCESS

        self.client.loop.side_effect = deliver
        clock = iter([0, 0, 0.1, 0.2, 5, 5, 5, 5])
        with patch.object(serial_smoke_test.time, "monotonic", side_effect=lambda: next(clock, 10)):
            self.read(emit=lines.append)
        self.assertIn(" ebus/5/circuit-15 (Kitchen)/meter/active-power: 12", lines[0])
        self.assertIn(" ebus/5/circuit-15 (Kitchen)/info/name: Kitchen", lines[1])

    def test_connection_rejection(self):
        def reject(timeout):
            self.client.on_connect(self.client, None, None, SimpleNamespace(is_failure=True), None)
            return mqtt.MQTT_ERR_CONN_REFUSED

        self.client.loop.side_effect = reject
        with self.assertRaisesRegex(RuntimeError, "connection rejected"):
            self.read()
        self.client.disconnect.assert_called_once()

    def test_subscription_rejection(self):
        def reject(timeout):
            self.client.on_connect(self.client, None, None, SimpleNamespace(is_failure=False), None)
            self.client.on_subscribe(self.client, None, 1, [SimpleNamespace(is_failure=True)], None)
            return mqtt.MQTT_ERR_SUCCESS

        self.client.loop.side_effect = reject
        with self.assertRaisesRegex(RuntimeError, "subscription rejected"):
            self.read()
        self.client.disconnect.assert_called_once()

    def test_subscribe_call_failure(self):
        self.client.subscribe.return_value = (mqtt.MQTT_ERR_NO_CONN, None)

        def reject(timeout):
            self.client.on_connect(self.client, None, None, SimpleNamespace(is_failure=False), None)
            return mqtt.MQTT_ERR_SUCCESS

        self.client.loop.side_effect = reject
        with self.assertRaisesRegex(RuntimeError, "subscribe failed"):
            self.read()

    def test_connection_lost(self):
        self.client.loop.return_value = mqtt.MQTT_ERR_CONN_LOST
        with self.assertRaisesRegex(RuntimeError, "connection lost"):
            self.read(duration=None)
        self.client.disconnect.assert_called_once()

    def test_main_streams_messages(self):
        with patch.object(serial_smoke_test.getpass, "getpass", return_value="secret"), \
                patch.object(serial_smoke_test, "stream_messages") as stream, \
                contextlib.redirect_stdout(io.StringIO()):
            result = serial_smoke_test.main(["--host", "panel.local", "--username", "ab-1234", "--ca-file", "ca.pem"])
        self.assertEqual(result, 0)
        stream.assert_called_once_with("panel.local", 8883, "ab-1234", "secret", "ca.pem", 10.0, None)

    def test_main_passes_duration(self):
        with patch.object(serial_smoke_test.getpass, "getpass", return_value="secret"), \
                patch.object(serial_smoke_test, "stream_messages") as stream:
            serial_smoke_test.main(["--host", "h", "--username", "u", "--ca-file", "c", "--duration", "5"])
        self.assertEqual(stream.call_args.args[-1], 5.0)

    def test_main_handles_ctrl_c(self):
        with patch.object(serial_smoke_test.getpass, "getpass", return_value="secret"), \
                patch.object(serial_smoke_test, "stream_messages", side_effect=KeyboardInterrupt), \
                contextlib.redirect_stderr(io.StringIO()):
            result = serial_smoke_test.main(["--host", "h", "--username", "u", "--ca-file", "c"])
        self.assertEqual(result, 130)

    def test_main_uses_global_configuration_without_prompt(self):
        output = io.StringIO()
        settings = {
            "MQTT_HOST": "panel.local",
            "MQTT_USERNAME": "ab-1234",
            "MQTT_PASSWORD": "secret",
            "MQTT_CA_FILE": "ca.pem",
        }
        with patch.multiple(serial_smoke_test, **settings), \
                patch.object(serial_smoke_test.getpass, "getpass") as prompt, \
                patch.object(serial_smoke_test, "stream_messages") as stream, \
                contextlib.redirect_stdout(output):
            result = serial_smoke_test.main([])
        self.assertEqual(result, 0)
        prompt.assert_not_called()
        stream.assert_called_once_with("panel.local", 8883, "ab-1234", "secret", "ca.pem", 10.0, None)

    def test_command_line_overrides_global_configuration(self):
        settings = {
            "MQTT_HOST": "default.local",
            "MQTT_USERNAME": "default",
            "MQTT_PASSWORD": "secret",
            "MQTT_CA_FILE": "default.pem",
        }
        with patch.multiple(serial_smoke_test, **settings), \
                patch.object(serial_smoke_test, "stream_messages") as stream, \
                contextlib.redirect_stdout(io.StringIO()):
            result = serial_smoke_test.main(["--host", "panel.local", "--username", "ab-1234", "--ca-file", "ca.pem"])
        self.assertEqual(result, 0)
        stream.assert_called_once_with("panel.local", 8883, "ab-1234", "secret", "ca.pem", 10.0, None)

    def test_partial_manual_configuration_reports_error_before_prompt(self):
        with patch.multiple(serial_smoke_test, MQTT_HOST="panel.local", MQTT_USERNAME="", MQTT_CA_FILE=""), \
                patch.object(serial_smoke_test.getpass, "getpass") as prompt, \
                contextlib.redirect_stderr(io.StringIO()) as output, \
                self.assertRaises(SystemExit) as exc:
            serial_smoke_test.main([])
        self.assertEqual(exc.exception.code, 2)
        self.assertIn("manual MQTT connection requires", output.getvalue())
        prompt.assert_not_called()

    def test_automatic_discovery_and_registration(self):
        panel = {"serial_number": "ab-1234", "hostname": "span-ab-1234.local",
                 "addresses": ["2001:db8::1", "192.0.2.5"]}
        auth = SimpleNamespace(
            discover_panels=MagicMock(return_value=[panel]),
            register_with_panel=MagicMock(return_value={
                "serialNumber": "ab-1234", "ebusBrokerUsername": "ab-1234",
                "ebusBrokerPassword": "mqtt-secret",
                "ebusBrokerHost": "span-ab-1234.local", "ebusBrokerMqttsPort": 8883,
            }),
        )
        ca = MagicMock(return_value=Path("ca.pem"))
        with patch.object(serial_smoke_test, "load_span_auth", return_value=auth), \
                patch.dict(sys.modules, {"span_auth_utils": SimpleNamespace(ensure_ca_cert=ca)}):
            connection = serial_smoke_test.discover_and_register("home-pass", "AB-1234", 3.2)
        self.assertEqual(connection, ("192.0.2.5", 8883, "ab-1234", "mqtt-secret", "ca.pem"))
        auth.discover_panels.assert_called_once_with(timeout=4)
        auth.register_with_panel.assert_called_once_with("192.0.2.5", "home-pass", serial="ab-1234")
        ca.assert_called_once_with("ab-1234", "192.0.2.5")

    def test_discovery_rejects_multiple_panels(self):
        auth = SimpleNamespace(discover_panels=MagicMock(return_value=[
            {"serial_number": "one"}, {"serial_number": "two"},
        ]))
        with patch.object(serial_smoke_test, "load_span_auth", return_value=auth):
            with self.assertRaisesRegex(RuntimeError, "multiple panels"):
                serial_smoke_test.discover_and_register("home-pass")

    def test_registration_rejects_wrong_panel(self):
        panel = {"serial_number": "one", "hostname": "one.local", "addresses": ["192.0.2.5"]}
        auth = SimpleNamespace(discover_panels=MagicMock(return_value=[panel]),
                               register_with_panel=MagicMock(return_value={"serialNumber": "two"}))
        with patch.object(serial_smoke_test, "load_span_auth", return_value=auth):
            with self.assertRaisesRegex(RuntimeError, "serial does not match"):
                serial_smoke_test.discover_and_register("home-pass")

    def test_registration_failure_is_reported(self):
        panel = {"serial_number": "one", "hostname": "one.local", "addresses": ["192.0.2.5"]}
        auth = SimpleNamespace(discover_panels=MagicMock(return_value=[panel]),
                               register_with_panel=MagicMock(return_value=None))
        with patch.object(serial_smoke_test, "load_span_auth", return_value=auth):
            with self.assertRaisesRegex(RuntimeError, "registration failed"):
                serial_smoke_test.discover_and_register("home-pass")

    def test_ipv6_address_is_bracketed_for_http(self):
        panel = {"serial_number": "one", "hostname": "one.local", "addresses": ["2001:db8::1"]}
        auth = SimpleNamespace(discover_panels=MagicMock(return_value=[panel]),
                               register_with_panel=MagicMock(return_value={
                                   "serialNumber": "one", "ebusBrokerPassword": "mqtt-secret",
                               }))
        ca = MagicMock(return_value=Path("ca.pem"))
        with patch.object(serial_smoke_test, "load_span_auth", return_value=auth), \
                patch.dict(sys.modules, {"span_auth_utils": SimpleNamespace(ensure_ca_cert=ca)}):
            connection = serial_smoke_test.discover_and_register("home-pass")
        self.assertEqual(connection, ("2001:db8::1", 8883, "one", "mqtt-secret", "ca.pem"))
        auth.register_with_panel.assert_called_once_with("[2001:db8::1]", "home-pass", serial="one")
        ca.assert_called_once_with("one", "[2001:db8::1]")

    def test_main_registers_with_global_passphrase(self):
        settings = {"MQTT_HOST": "", "MQTT_USERNAME": "", "MQTT_CA_FILE": "",
                    "HOP_PASSPHRASE": "home-pass", "PANEL_SERIAL": "ab-1234"}
        connection = ("192.0.2.5", 8883, "ab-1234", "mqtt-secret", "ca.pem")
        with patch.multiple(serial_smoke_test, **settings), \
                patch.object(serial_smoke_test.getpass, "getpass") as prompt, \
                patch.object(serial_smoke_test, "discover_and_register", return_value=connection) as register, \
                patch.object(serial_smoke_test, "stream_messages") as stream, \
                contextlib.redirect_stdout(io.StringIO()):
            result = serial_smoke_test.main(["--port", "8884"])
        self.assertEqual(result, 0)
        prompt.assert_not_called()
        register.assert_called_once_with("home-pass", "ab-1234", 3.0)
        stream.assert_called_once_with("192.0.2.5", 8884, "ab-1234", "mqtt-secret", "ca.pem", 10.0, None)


if __name__ == "__main__":
    unittest.main()
