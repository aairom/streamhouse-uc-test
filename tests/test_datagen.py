import io
import json
import threading
from datetime import UTC, datetime, timedelta

import pytest

from streamhouse_retail import datagen
from streamhouse_retail.datagen import (
    Event, KafkaPublisher, ListPublisher, Simulator, StdoutPublisher, Storyline, build_simulator, main,
    parse_args, run_history, run_live,
)
from streamhouse_retail.errors import ProducerError, StreamhouseError
from streamhouse_retail.seed import HERO_SKU, HERO_WAREHOUSE, Reference
from streamhouse_retail.topics import TOPICS, parse_ts, validate_record

START = datetime(2026, 1, 1, tzinfo=UTC)


def _events(ref, seed=42, hours=40, storyline=True):
    sim = Simulator(ref, seed=seed, start=START, storyline=Storyline(enabled=storyline))
    out = sim.bootstrap()
    sim.start_storyline()
    out += list(sim.iter_until(sim.now + hours * 3600))
    return sim, out


def test_same_seed_same_events(ref):
    assert _events(ref)[1] == _events(ref)[1]
    assert _events(ref, seed=1)[1] != _events(ref, seed=2)[1]


def test_events_conform_to_contract(ref):
    _, events = _events(ref, hours=12)
    assert {e.topic for e in events} == {"orders", "inventory_levels", "shipment_events"}
    for e in events:
        validate_record(TOPICS[e.topic], e.value)
        assert e.key == e.value[TOPICS[e.topic].key]


def test_bootstrap_covers_every_stock_key(ref):
    sim = Simulator(ref, start=START)
    inv = sim.bootstrap()
    assert len(inv) == len(ref.products) * len(ref.warehouses)
    assert all(e.value["reserved"] == 0 for e in inv)


def test_storyline_creates_backorders_and_late_deliveries(ref):
    _, events = _events(ref, hours=130)
    ship = [e.value for e in events if e.topic == "shipment_events"]
    backordered = {v["order_id"] for v in ship if v["status"] == "BACKORDERED"}
    assert backordered, "flash sale must drain the hero SKU"
    assert any(v["warehouse"] == HERO_WAREHOUSE for v in ship if v["status"] == "BACKORDERED")
    late = [v for v in ship if v["status"] == "DELIVERED"
            and parse_ts(v["event_ts"]) > parse_ts(v["promised_delivery_by"])]
    assert late


def test_no_storyline_has_no_hero_drain(ref):
    def hero_orders(storyline):
        _, events = _events(ref, hours=30, storyline=storyline)
        return sum(1 for e in events if e.topic == "orders" and e.value["sku"] == HERO_SKU)

    assert hero_orders(True) > hero_orders(False) + 20


def test_stock_never_negative_and_reserved_consistent(ref):
    sim, _ = _events(ref, hours=60)
    for on_hand, reserved in sim.stock.values():
        assert on_hand >= 0 and 0 <= reserved <= on_hand + 1000


def test_storyline_phases():
    s = Storyline()
    assert s.phase(0) == "baseline"
    s.anchor = 0
    assert s.phase(0) == "warm-up"
    assert s.phase(1.5 * 3600) == "flash-sale"
    assert s.phase(2.5 * 3600) == "flash-sale+carrier-delay-wave"
    assert s.phase(5 * 3600) == "carrier-delay-wave"
    assert s.phase(9 * 3600) == "aftermath"
    assert s.phase(21 * 3600) == "recovery"
    assert Storyline(enabled=False, anchor=0).hours(5) is None


def test_invalid_inputs(ref):
    with pytest.raises(StreamhouseError):
        Simulator(ref, rate_per_hour=0)
    with pytest.raises(StreamhouseError):
        Simulator(Reference([], [], [], []))


def test_run_history_publishes_in_time_order(ref):
    sim = build_simulator(ref, 3, 0.5, 40.0, True, now=START)
    pub = ListPublisher()
    counts = run_history(sim, pub, START.timestamp())
    assert counts["orders"] > 100 and sum(counts.values()) == len(pub.events)
    stamps = [e.value.get("event_ts") or e.value.get("order_ts") or e.value["as_of"] for e in pub.events]
    assert stamps == sorted(stamps)
    assert sim.now == START.timestamp()


def test_run_live_respects_duration_and_stop(ref):
    sim = Simulator(ref, start=START)
    pub = ListPublisher()
    ticks = iter(range(1000))
    stop = threading.Event()
    counts = run_live(sim, pub, speed=600, duration=5, stop=stop, clock=lambda: float(next(ticks)),
                      sleep=lambda s: None)
    assert counts and pub.events
    stop.set()
    assert run_live(sim, ListPublisher(), 1, None, stop) == {}


def test_stdout_publisher():
    buf = io.StringIO()
    pub = StdoutPublisher(buf)
    pub.send(Event("orders", "k", {"a": 1}))
    pub.close()
    assert json.loads(buf.getvalue()) == {"topic": "orders", "key": "k", "value": {"a": 1}}


class _FakeProducer:
    def __init__(self, fail_buffer=0, remaining=0, deliver_error=None):
        self.sent, self.fail_buffer, self.remaining, self.deliver_error = [], fail_buffer, remaining, deliver_error

    def produce(self, topic, key, value, on_delivery):
        if self.fail_buffer > 0:
            self.fail_buffer -= 1
            raise BufferError
        self.sent.append((topic, key, value))
        msg = type("M", (), {"topic": lambda s: topic})()
        on_delivery(self.deliver_error, msg)

    def poll(self, t):
        return 0

    def flush(self, t):
        return self.remaining


def test_kafka_publisher_success_and_backpressure():
    fake = _FakeProducer(fail_buffer=2)
    pub = KafkaPublisher("x", producer=fake)
    pub.send(Event("orders", "k", {"a": 1}))
    pub.close()
    assert pub.delivered == 1 and fake.sent[0][1] == b"k"


def test_kafka_publisher_failures():
    pub = KafkaPublisher("x", producer=_FakeProducer(deliver_error="broker down"), max_errors=1)
    pub.send(Event("orders", "k", {}))
    with pytest.raises(ProducerError):
        pub.flush()
    pub.send(Event("orders", "k", {}))
    with pytest.raises(ProducerError):
        pub.send(Event("orders", "k", {}))
    with pytest.raises(ProducerError):
        KafkaPublisher("x", producer=_FakeProducer(remaining=3)).flush()
    with pytest.raises(ProducerError):
        KafkaPublisher("x", producer=_FakeProducer(fail_buffer=1000)).send(Event("t", "k", {}))


def test_parse_args_validation():
    assert parse_args([]).seed == 42
    with pytest.raises(SystemExit):
        parse_args(["--speed", "0"])


def test_main_dry_run(capsys):
    assert main(["--dry-run", "--no-live"]) == 0
    lines = capsys.readouterr().out.strip().splitlines()
    assert len(lines) == 36 and json.loads(lines[0])["topic"] == "inventory_levels"


def test_main_dry_run_history_and_live(capsys):
    assert main(["--dry-run", "--history", "0.05", "--duration", "0.6", "--speed", "3000"]) == 0
    topics = {json.loads(l)["topic"] for l in capsys.readouterr().out.splitlines()}
    assert "orders" in topics


def test_main_reports_errors(monkeypatch, capsys):
    monkeypatch.setattr(datagen, "default_reference", lambda: Reference([], [], [], []))
    assert main(["--dry-run", "--no-live"]) == 2
