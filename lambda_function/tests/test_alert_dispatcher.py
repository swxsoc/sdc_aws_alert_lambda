import json
import os
import sys
import types
from pathlib import Path

import pandas as pd
import pytest
from botocore.exceptions import ClientError

SRC_DIR = Path(__file__).resolve().parents[1] / "src"
if str(SRC_DIR) not in sys.path:
    sys.path.insert(0, str(SRC_DIR))

from alert_dispatcher import AlertDispatcher, handle_event


class FakeSecretsClient:
    def get_secret_value(self, SecretId):
        secrets = {
            "arn:client-id": {"gcn_client_id": "client-id-value"},
            "arn:client-secret": {"gcn_client_secret": "client-secret-value"},
        }
        return {"SecretString": json.dumps(secrets[SecretId])}


class FakeSession:
    def client(self, service_name):
        if service_name == "secretsmanager":
            return FakeSecretsClient()
        if service_name == "ssm":
            return FakeSSMClient()
        raise AssertionError(f"Unexpected service: {service_name}")


class ParameterNotFoundError(ClientError):
    def __init__(self):
        super().__init__(
            error_response={"Error": {"Code": "ParameterNotFound"}},
            operation_name="GetParameter",
        )


class FakeSSMClient:
    parameter_values = {}  # noqa

    def get_parameter(self, *, Name):
        if Name not in self.parameter_values:
            raise ParameterNotFoundError()
        return {"Parameter": {"Name": Name, "Value": self.parameter_values[Name]}}

    def put_parameter(self, *, Name, Value, Type, Overwrite):
        assert Type == "String"
        assert Overwrite is True
        self.parameter_values[Name] = Value


class FakeProducer:
    instances = []  # noqa
    flush_result = 0

    def __init__(self, client_id, client_secret, domain, **kwargs):
        self.client_id = client_id
        self.client_secret = client_secret
        self.domain = domain
        self.kwargs = kwargs
        self.messages = []
        FakeProducer.instances.append(self)

    def produce(self, topic, data):
        self.messages.append((topic, json.loads(data.decode())))

    def flush(self, timeout=None):
        self.flush_timeout = timeout
        return self.flush_result


@pytest.fixture(autouse=True)
def clear_producer_instances():
    FakeProducer.instances.clear()
    FakeProducer.flush_result = 0
    FakeSSMClient.parameter_values.clear()
    yield
    FakeProducer.instances.clear()
    FakeProducer.flush_result = 0
    FakeSSMClient.parameter_values.clear()


@pytest.fixture
def alert_dispatcher_module(monkeypatch):
    import alert_dispatcher as alert_dispatcher_module

    fake_boto3 = types.ModuleType("boto3")
    fake_boto3.session = types.SimpleNamespace(Session=lambda: FakeSession())
    fake_boto3.client = lambda service_name: FakeSession().client(service_name)
    fake_gcn_kafka = types.ModuleType("gcn_kafka")
    fake_gcn_kafka.Producer = FakeProducer

    monkeypatch.setattr(alert_dispatcher_module, "boto3", fake_boto3)
    monkeypatch.setitem(sys.modules, "boto3", fake_boto3)
    monkeypatch.setitem(sys.modules, "gcn_kafka", fake_gcn_kafka)
    monkeypatch.setenv("GCN_CLIENT_ID_SECRET_ARN", "arn:client-id")
    monkeypatch.setenv("GCN_CLIENT_SECRET_SECRET_ARN", "arn:client-secret")
    monkeypatch.setenv(
        "GOES_XRS_HEARTBEAT_STATE_PARAMETER",
        "/test/goes_xrs/heartbeat_last_date_utc",
    )
    monkeypatch.delenv("GCN_CLIENT_ID", raising=False)
    monkeypatch.delenv("GCN_CLIENT_SECRET", raising=False)
    return alert_dispatcher_module


def _run_flux_sequence(monkeypatch, alert_dispatcher_module, fluxes):
    start_time = pd.Timestamp("2026-03-25T11:50:00Z")
    clock = {"now": start_time}
    readings = [
        {
            "time_tag": start_time.isoformat(),
            "energy": "0.1-0.8nm",
            "flux": fluxes[0],
        }
    ]

    class FakeDateTime:
        @staticmethod
        def now(tz=None):
            return clock["now"].to_pydatetime()

    monkeypatch.setattr(
        AlertDispatcher,
        "_read_goes_xrs_data",
        staticmethod(lambda: pd.DataFrame(readings)),
    )
    monkeypatch.setattr(alert_dispatcher_module, "datetime", FakeDateTime)

    for minute, flux in enumerate(fluxes[1:], start=1):
        sample_time = start_time + pd.Timedelta(value=minute, unit="min")
        readings.append(
            {
                "time_tag": sample_time.isoformat(),
                "energy": "0.1-0.8nm",
                "flux": flux,
            }
        )
        clock["now"] = sample_time
        AlertDispatcher("get_GOESXRS_alert_stream").goes_xrs_alert_stream()

    return [
        (topic, payload)
        for producer in FakeProducer.instances
        for topic, payload in producer.messages
        if topic.endswith("flare_alert") and payload["alert_tense"] == "current"
    ]


def test_handle_event_rejects_missing_resources():
    response = handle_event({}, {})
    assert response["statusCode"] == 500
    assert "resources" in json.loads(response["body"])["error"]


def test_alert_dispatcher_loads_secrets(monkeypatch, alert_dispatcher_module):
    AlertDispatcher("get_GOESXRS_alert_stream")
    assert os.environ["GCN_CLIENT_ID"] == "client-id-value"
    assert os.environ["GCN_CLIENT_SECRET"] == "client-secret-value"


def test_secret_parser_accepts_uppercase_json_keys():
    secret = AlertDispatcher._parse_secret_string(
        json.dumps(
            {
                "GCN_CLIENT_ID": "client-id-value",
                "GCN_CLIENT_SECRET": "client-secret-value",
            }
        )
    )

    assert (
        AlertDispatcher._get_secret_value(secret, "GCN_CLIENT_ID") == "client-id-value"
    )
    assert (
        AlertDispatcher._get_secret_value(secret, "GCN_CLIENT_SECRET")
        == "client-secret-value"
    )


def test_secret_parser_accepts_dotenv_text():
    secret = AlertDispatcher._parse_secret_string(
        """
        GCN_CLIENT_ID=client-id-value
        GCN_CLIENT_SECRET="client-secret-value"
        """
    )

    assert (
        AlertDispatcher._get_secret_value(secret, "GCN_CLIENT_ID") == "client-id-value"
    )
    assert (
        AlertDispatcher._get_secret_value(secret, "GCN_CLIENT_SECRET")
        == "client-secret-value"
    )


def test_load_secrets_skips_boto3_when_credentials_are_already_set(monkeypatch):
    monkeypatch.setenv("GCN_CLIENT_ID", "client-id-value")
    monkeypatch.setenv("GCN_CLIENT_SECRET", "client-secret-value")
    monkeypatch.setenv("GCN_CLIENT_ID_SECRET_ARN", "arn:client-id")
    monkeypatch.setenv("GCN_CLIENT_SECRET_SECRET_ARN", "arn:client-secret")
    monkeypatch.delitem(sys.modules, "boto3", raising=False)

    AlertDispatcher("get_GOESXRS_alert_stream")

    assert os.environ["GCN_CLIENT_ID"] == "client-id-value"
    assert os.environ["GCN_CLIENT_SECRET"] == "client-secret-value"


def test_goes_alert_stream_publishes_flux_and_threshold_alert(
    monkeypatch, alert_dispatcher_module
):
    now = pd.Timestamp("2026-03-25T12:00:00Z")
    frame = pd.DataFrame(
        [
            {"time_tag": "2026-03-25T11:50:00Z", "energy": "0.1-0.8nm", "flux": 4e-6},
            {"time_tag": "2026-03-25T11:56:00Z", "energy": "0.1-0.8nm", "flux": 2e-6},
            {"time_tag": "2026-03-25T11:58:00Z", "energy": "0.1-0.8nm", "flux": 5.1e-6},
            {"time_tag": "2026-03-25T11:59:00Z", "energy": "0.05-0.4nm", "flux": 1e-7},
        ]
    )

    class FakeDateTime:
        @staticmethod
        def now(tz=None):
            return now.to_pydatetime()

    monkeypatch.setattr(
        AlertDispatcher, "_read_goes_xrs_data", staticmethod(lambda: frame.copy())
    )
    monkeypatch.setattr(alert_dispatcher_module, "datetime", FakeDateTime)

    AlertDispatcher("get_GOESXRS_alert_stream").goes_xrs_alert_stream()

    producer = FakeProducer.instances[-1]
    assert producer.client_id == "client-id-value"
    assert producer.client_secret == "client-secret-value"
    assert producer.domain == "test.gcn.nasa.gov"

    topics = [topic for topic, _ in producer.messages]
    assert "gcn.notices.swxsoc.goes_xrs_flux" in topics
    assert "gcn.notices.swxsoc.goes_xrs_c5flare_alert" in topics

    alert_payload = next(
        payload
        for topic, payload in producer.messages
        if topic == "gcn.notices.swxsoc.goes_xrs_c5flare_alert"
        and payload["alert_type"] == "C5 Flare Alert"
    )
    assert alert_payload["alert_tense"] == "current"
    assert alert_payload["alert_type"] == "C5 Flare Alert"


def test_goes_alert_stream_only_alerts_when_latest_pair_crosses_threshold(
    monkeypatch, alert_dispatcher_module
):
    now = pd.Timestamp("2026-03-25T12:00:00Z")
    frame = pd.DataFrame(
        [
            {"time_tag": "2026-03-25T11:50:00Z", "energy": "0.1-0.8nm", "flux": 4e-6},
            {"time_tag": "2026-03-25T11:56:00Z", "energy": "0.1-0.8nm", "flux": 6e-6},
            {"time_tag": "2026-03-25T11:58:00Z", "energy": "0.1-0.8nm", "flux": 7e-6},
        ]
    )

    class FakeDateTime:
        @staticmethod
        def now(tz=None):
            return now.to_pydatetime()

    monkeypatch.setattr(
        AlertDispatcher, "_read_goes_xrs_data", staticmethod(lambda: frame.copy())
    )
    monkeypatch.setattr(alert_dispatcher_module, "datetime", FakeDateTime)

    AlertDispatcher("get_GOESXRS_alert_stream").goes_xrs_alert_stream()

    topics = [
        topic
        for topic, payload in FakeProducer.instances[-1].messages
        if not payload.get("alert_type", "").endswith("Heartbeat")
    ]
    assert "gcn.notices.swxsoc.goes_xrs_flux" in topics
    assert "gcn.notices.swxsoc.goes_xrs_c5flare_alert" not in topics


def test_goes_alert_stream_limits_kafka_flush_time(
    monkeypatch, alert_dispatcher_module
):
    now = pd.Timestamp("2026-03-25T12:00:00Z")
    frame = pd.DataFrame(
        [
            {"time_tag": "2026-03-25T11:50:00Z", "energy": "0.1-0.8nm", "flux": 4e-6},
            {"time_tag": "2026-03-25T11:56:00Z", "energy": "0.1-0.8nm", "flux": 6e-6},
            {"time_tag": "2026-03-25T11:58:00Z", "energy": "0.1-0.8nm", "flux": 7e-6},
        ]
    )

    class FakeDateTime:
        @staticmethod
        def now(tz=None):
            return now.to_pydatetime()

    monkeypatch.setenv("GCN_PRODUCER_FLUSH_TIMEOUT_SECONDS", "2")
    monkeypatch.setattr(
        AlertDispatcher, "_read_goes_xrs_data", staticmethod(lambda: frame.copy())
    )
    monkeypatch.setattr(alert_dispatcher_module, "datetime", FakeDateTime)
    FakeProducer.flush_result = 1

    with pytest.raises(TimeoutError, match="Timed out delivering messages"):
        AlertDispatcher("get_GOESXRS_alert_stream").goes_xrs_alert_stream()

    assert FakeProducer.instances[-1].flush_timeout == 2


def test_goes_alert_stream_sends_threshold_topic_heartbeats(
    monkeypatch, alert_dispatcher_module
):
    now = pd.Timestamp("2026-03-25T12:00:00Z")
    frame = pd.DataFrame(
        [
            {"time_tag": "2026-03-25T11:50:00Z", "energy": "0.1-0.8nm", "flux": 4e-6},
            {"time_tag": "2026-03-25T11:56:00Z", "energy": "0.1-0.8nm", "flux": 6e-6},
            {"time_tag": "2026-03-25T11:58:00Z", "energy": "0.1-0.8nm", "flux": 7e-6},
        ]
    )

    class FakeDateTime:
        @staticmethod
        def now(tz=None):
            return now.to_pydatetime()

    monkeypatch.setattr(
        AlertDispatcher, "_read_goes_xrs_data", staticmethod(lambda: frame.copy())
    )
    monkeypatch.setattr(alert_dispatcher_module, "datetime", FakeDateTime)

    AlertDispatcher("get_GOESXRS_alert_stream").goes_xrs_alert_stream()

    producer = FakeProducer.instances[-1]
    expected_topics = [
        f"gcn.notices.swxsoc.goes_xrs_{severity.lower()}flare_alert"
        for severity in ["X10", "X5", "X1", "M5", "M1", "C5"]
    ]

    for topic in expected_topics:
        heartbeat_payload = next(
            payload
            for produced_topic, payload in producer.messages
            if produced_topic == topic and payload["alert_type"].endswith("Heartbeat")
        )
        assert heartbeat_payload["alert_tense"] == "test"
        assert heartbeat_payload["description"].startswith("Heartbeat to keep")
        assert heartbeat_payload["description"].endswith("Not a flare.")


def test_goes_alert_stream_sends_heartbeat_only_once_per_day(
    monkeypatch, alert_dispatcher_module
):
    now_holder = [pd.Timestamp("2026-03-25T12:00:00Z")]
    frame = pd.DataFrame(
        [
            {"time_tag": "2026-03-25T11:50:00Z", "energy": "0.1-0.8nm", "flux": 4e-6},
            {"time_tag": "2026-03-25T11:56:00Z", "energy": "0.1-0.8nm", "flux": 6e-6},
            {"time_tag": "2026-03-25T11:58:00Z", "energy": "0.1-0.8nm", "flux": 7e-6},
        ]
    )

    class FakeDateTime:
        @staticmethod
        def now(tz=None):
            return now_holder[0].to_pydatetime()

    monkeypatch.setattr(
        AlertDispatcher, "_read_goes_xrs_data", staticmethod(lambda: frame.copy())
    )
    monkeypatch.setattr(alert_dispatcher_module, "datetime", FakeDateTime)

    dispatcher = AlertDispatcher("get_GOESXRS_alert_stream")
    dispatcher.goes_xrs_alert_stream()
    dispatcher.goes_xrs_alert_stream()

    all_messages = [
        message for producer in FakeProducer.instances for message in producer.messages
    ]
    heartbeats = [
        (topic, payload)
        for topic, payload in all_messages
        if payload.get("alert_type", "").endswith("Heartbeat")
    ]
    assert len(heartbeats) == 6

    now_holder[0] = pd.Timestamp("2026-03-26T01:00:00Z")
    dispatcher.goes_xrs_alert_stream()
    all_messages = [
        message for producer in FakeProducer.instances for message in producer.messages
    ]
    heartbeats = [
        (topic, payload)
        for topic, payload in all_messages
        if payload.get("alert_type", "").endswith("Heartbeat")
    ]
    assert len(heartbeats) == 12


def test_goes_alert_stream_allows_noaa_feed_lag(monkeypatch, alert_dispatcher_module):
    now = pd.Timestamp("2026-03-25T12:00:00Z")
    frame = pd.DataFrame(
        [
            {"time_tag": "2026-03-25T11:45:00Z", "energy": "0.1-0.8nm", "flux": 4e-6},
            {"time_tag": "2026-03-25T11:49:00Z", "energy": "0.1-0.8nm", "flux": 4e-6},
            {"time_tag": "2026-03-25T11:53:00Z", "energy": "0.1-0.8nm", "flux": 7e-6},
        ]
    )

    class FakeDateTime:
        @staticmethod
        def now(tz=None):
            return now.to_pydatetime()

    monkeypatch.setattr(
        AlertDispatcher, "_read_goes_xrs_data", staticmethod(lambda: frame.copy())
    )
    monkeypatch.setattr(alert_dispatcher_module, "datetime", FakeDateTime)

    AlertDispatcher("get_GOESXRS_alert_stream").goes_xrs_alert_stream()

    producer = FakeProducer.instances[-1]
    topics = [topic for topic, _ in producer.messages]
    assert "gcn.notices.swxsoc.goes_xrs_flux" in topics
    assert "gcn.notices.swxsoc.goes_xrs_c5flare_alert" in topics


def test_goes_alert_stream_skips_stale_noaa_feed(monkeypatch, alert_dispatcher_module):
    now = pd.Timestamp("2026-03-25T12:00:00Z")
    frame = pd.DataFrame(
        [
            {"time_tag": "2026-03-25T11:35:00Z", "energy": "0.1-0.8nm", "flux": 4e-6},
            {"time_tag": "2026-03-25T11:40:00Z", "energy": "0.1-0.8nm", "flux": 7e-6},
        ]
    )

    class FakeDateTime:
        @staticmethod
        def now(tz=None):
            return now.to_pydatetime()

    monkeypatch.setattr(
        AlertDispatcher, "_read_goes_xrs_data", staticmethod(lambda: frame.copy())
    )
    monkeypatch.setattr(alert_dispatcher_module, "datetime", FakeDateTime)

    AlertDispatcher("get_GOESXRS_alert_stream").goes_xrs_alert_stream()

    producer = FakeProducer.instances[-1]
    topics = [topic for topic, _ in producer.messages]
    assert "gcn.notices.swxsoc.goes_xrs_flux" not in topics
    assert "gcn.notices.swxsoc.goes_xrs_c5flare_alert" in topics


def test_goes_alert_stream_publishes_threshold_end_alert(
    monkeypatch, alert_dispatcher_module
):
    now = pd.Timestamp("2026-03-25T12:00:00Z")
    frame = pd.DataFrame(
        [
            {"time_tag": "2026-03-25T11:54:00Z", "energy": "0.1-0.8nm", "flux": 6e-6},
            {"time_tag": "2026-03-25T11:56:00Z", "energy": "0.1-0.8nm", "flux": 6e-6},
            {"time_tag": "2026-03-25T11:58:00Z", "energy": "0.1-0.8nm", "flux": 4e-6},
        ]
    )

    class FakeDateTime:
        @staticmethod
        def now(tz=None):
            return now.to_pydatetime()

    monkeypatch.setattr(
        AlertDispatcher, "_read_goes_xrs_data", staticmethod(lambda: frame.copy())
    )
    monkeypatch.setattr(alert_dispatcher_module, "datetime", FakeDateTime)

    AlertDispatcher("get_GOESXRS_alert_stream").goes_xrs_alert_stream()

    producer = FakeProducer.instances[-1]
    end_payload = next(
        payload
        for topic, payload in producer.messages
        if topic == "gcn.notices.swxsoc.goes_xrs_c5flare_alert"
        and payload["alert_type"] == "C5 Flare Alert End"
    )
    assert (
        end_payload["description"] == "GOES XRS flux has decreased below C5 threshold"
    )


@pytest.mark.parametrize(
    "crossed_count", range(1, 7), ids=["C5", "M1", "M5", "X1", "X5", "X10"]
)
def test_goes_alert_stream_emits_each_severity_as_flux_increases(
    monkeypatch, alert_dispatcher_module, crossed_count
):
    start_time = pd.Timestamp("2026-03-25T11:50:00Z")
    severities = ["C5", "M1", "M5", "X1", "X5", "X10"]
    fluxes = [1e-6, 6e-6, 1.1e-5, 5.1e-5, 1.1e-4, 5.1e-4, 1.1e-3]

    alerts = _run_flux_sequence(
        monkeypatch, alert_dispatcher_module, fluxes[: crossed_count + 1]
    )

    assert [
        (topic, payload["alert_type"], payload["alert_datetime"])
        for topic, payload in alerts
    ] == [
        (
            f"gcn.notices.swxsoc.goes_xrs_{severity.lower()}flare_alert",
            f"{severity} Flare Alert",
            (start_time + pd.Timedelta(value=minute, unit="min")).isoformat(),
        )
        for minute, severity in enumerate(severities[:crossed_count], start=1)
    ]


@pytest.mark.parametrize(
    "crossed_count", range(1, 7), ids=["X10", "X5", "X1", "M5", "M1", "C5"]
)
def test_goes_alert_stream_emits_each_end_alert_as_flux_decreases(
    monkeypatch, alert_dispatcher_module, crossed_count
):
    start_time = pd.Timestamp("2026-03-25T11:50:00Z")
    severities = ["X10", "X5", "X1", "M5", "M1", "C5"]
    fluxes = [1.2e-3, 5.5e-4, 1.2e-4, 5.5e-5, 1.2e-5, 5.5e-6, 1e-6]

    alerts = _run_flux_sequence(
        monkeypatch, alert_dispatcher_module, fluxes[: crossed_count + 1]
    )

    assert [
        (topic, payload["alert_type"], payload["alert_datetime"])
        for topic, payload in alerts
    ] == [
        (
            f"gcn.notices.swxsoc.goes_xrs_{severity.lower()}flare_alert",
            f"{severity} Flare Alert End",
            (start_time + pd.Timedelta(value=minute, unit="min")).isoformat(),
        )
        for minute, severity in enumerate(severities[:crossed_count], start=1)
    ]


def test_handle_event_dispatches_matching_rule(monkeypatch, alert_dispatcher_module):
    called = {"executed": False}

    def fake_execute(self):
        called["executed"] = True

    monkeypatch.setattr(AlertDispatcher, "execute", fake_execute)
    event = {
        "resources": [
            "arn:aws:events:us-east-1:123456789012:rule/get_GOESXRS_alert_stream"
        ]
    }

    response = handle_event(event, {})

    assert response["statusCode"] == 200
    assert called["executed"] is True
