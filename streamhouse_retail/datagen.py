"""Synthetic order-fulfilment traffic for Northwind Outfitters.

A deterministic discrete-event simulator (`Simulator`) turns reference data into `Event`s for the raw
topics `orders`, `inventory_levels` and `shipment_events`. Publishers send them to Kafka, stdout or a list.

Time is simulated: `--speed 600` (the default) means one wall-clock second is ten simulated minutes, so a whole
fulfilment cycle (handling, transit, delivery) plays out in a couple of minutes.

Scripted storyline (starts when the live run starts, in simulated hours):
  +1h..+3h   FLASH SALE      demand for SKU-1001 jumps 30x and routes to WH-WEST, whose stock drains,
                             so later orders are BACKORDERED (SLA risk from a stock shortage)
  +2h..+8h   CARRIER WAVE    ECONOPOST at WH-EAST delays most parcels, and twice as long (SLA risk
                             from a carrier delay)
  +20h       RESTOCK         SKU-1001 is replenished at WH-WEST and the backorders ship (too late for most)

    python -m streamhouse_retail.datagen [--seed N] [--speed X] [--history DAYS] [--dry-run] [--reset]
"""

from __future__ import annotations

import argparse
import heapq
import json
import random
import signal
import sys
import threading
import time
from collections import Counter, defaultdict
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any, Callable, Iterator, Protocol

from streamhouse_retail.config import load_settings
from streamhouse_retail.errors import ProducerError, StreamhouseError
from streamhouse_retail.logging_utils import get_logger, setup_logging
from streamhouse_retail.seed import (
    FLAKY_CARRIER, FLAKY_WAREHOUSE, HERO_SKU, HERO_WAREHOUSE, Reference, default_reference,
)
from streamhouse_retail.topics import fmt_ts, get_topic, validate_record

log = get_logger(__name__)
HOUR = 3600.0
TICK_SECONDS = 0.5
CARRIER_MIX = {"SWIFTSHIP": 25.0, "ROADRUNNER": 40.0, "ECONOPOST": 35.0}
CHANNELS = (("web", 55), ("mobile", 30), ("marketplace", 15))
BACKORDER_REFRESH_H = 2.0
LOW_STOCK_RATIO = 0.2


@dataclass(frozen=True)
class Event:
    """One message for a topic. `value` is already validated against the topic contract."""
    topic: str
    key: str
    value: dict[str, Any]


@dataclass
class Storyline:
    """Scripted demo events, expressed in simulated hours since `anchor` (set when the live run starts)."""
    enabled: bool = True
    anchor: float | None = None
    flash: tuple[float, float] = (1.0, 3.0)
    carrier_wave: tuple[float, float] = (2.0, 8.0)
    restock_at: float = 20.0
    hero_boost: float = 30.0

    def hours(self, now: float) -> float | None:
        if not self.enabled or self.anchor is None:
            return None
        return (now - self.anchor) / HOUR

    def flash_active(self, now: float) -> bool:
        h = self.hours(now)
        return h is not None and self.flash[0] <= h < self.flash[1]

    def wave_active(self, now: float) -> bool:
        h = self.hours(now)
        return h is not None and self.carrier_wave[0] <= h < self.carrier_wave[1]

    def phase(self, now: float) -> str:
        h = self.hours(now)
        if h is None:
            return "baseline"
        names = [n for n, on in (("flash-sale", self.flash_active(now)),
                                 ("carrier-delay-wave", self.wave_active(now))) if on]
        if names:
            return "+".join(names)
        if h < self.flash[0]:
            return "warm-up"
        return "recovery" if h >= self.restock_at else "aftermath"


def _ts(epoch: float) -> str:
    return fmt_ts(datetime.fromtimestamp(epoch, UTC))


class Simulator:
    """Deterministic order/inventory/shipment simulation: the same seed and start give the same events."""

    def __init__(self, ref: Reference, seed: int = 42, start: datetime | None = None,
                 rate_per_hour: float = 40.0, storyline: Storyline | None = None) -> None:
        if rate_per_hour <= 0:
            raise StreamhouseError("rate_per_hour must be positive")
        if not (ref.products and ref.warehouses and ref.carriers and ref.customers):
            raise StreamhouseError("reference data is empty; run: python -m streamhouse_retail.seed")
        start = start or datetime.now(UTC)
        self.ref = ref
        self.rng = random.Random(seed)
        self.now = start.timestamp()
        self.rate = rate_per_hour / HOUR
        self.story = storyline or Storyline()
        self._tag = start.strftime("%y%m%d%H%M")
        self._counter = 0
        self._warehouses = {w.warehouse_id: w for w in ref.warehouses}
        self._carriers = {c.carrier_id: c for c in ref.carriers}
        self._carrier_weights = [CARRIER_MIX.get(c.carrier_id, 1.0) for c in ref.carriers]
        self._weights = [p.popularity for p in ref.products]
        self._initial = {(p.sku, w.warehouse_id): p.initial_stock for p in ref.products for w in ref.warehouses}
        self.stock: dict[tuple[str, str], list[int]] = {k: [v, 0] for k, v in self._initial.items()}
        self._hero_key = (HERO_SKU, HERO_WAREHOUSE)
        self._hold_hero = False
        self._pending_restock: set[tuple[str, str]] = set()
        self._backorders: dict[tuple[str, str], list[dict[str, Any]]] = defaultdict(list)
        self._heap: list[tuple[float, int, str, Any]] = []
        self._seq = 0
        self._out: list[Event] = []
        self._handlers: dict[str, Callable[[Any], None]] = {
            "order": self._on_order, "ship": self._on_ship, "status": self._on_status,
            "restock": self._on_restock, "hero_restock": self._on_hero_restock,
            "refresh": self._on_backorder_refresh,
        }
        self._push(self.now + self.rng.expovariate(self.rate), "order", None)

    # ---- scheduling ----------------------------------------------------------------------------
    def _push(self, due: float, kind: str, payload: Any) -> None:
        self._seq += 1
        heapq.heappush(self._heap, (due, self._seq, kind, payload))

    def bootstrap(self) -> list[Event]:
        """Opening inventory snapshot for every SKU and warehouse."""
        for key in self.stock:
            self._inventory(key)
        return self._drain()

    def start_storyline(self, at: float | None = None) -> None:
        """Anchor the scripted demo events at `at` (default: the current simulated time)."""
        if not self.story.enabled or self._hero_key not in self.stock:
            return
        self.story.anchor = self.now if at is None else at
        self._hold_hero = True
        self._push(self.story.anchor + self.story.restock_at * HOUR, "hero_restock", None)

    def iter_until(self, target: float) -> Iterator[Event]:
        """Yield every event due up to `target` (epoch seconds) in time order and advance the clock."""
        while self._heap and self._heap[0][0] <= target:
            due, _, kind, payload = heapq.heappop(self._heap)
            self.now = due
            self._handlers[kind](payload)
            yield from self._drain()
        self.now = max(self.now, target)

    def _drain(self) -> list[Event]:
        out, self._out = self._out, []
        return out

    def _emit(self, topic: str, key: str, record: dict[str, Any]) -> None:
        self._out.append(Event(topic, key, validate_record(get_topic(topic), record)))

    # ---- events --------------------------------------------------------------------------------
    def _inventory(self, key: tuple[str, str]) -> None:
        on_hand, reserved = self.stock[key]
        sku, wh = key
        self._emit("inventory_levels", f"{sku}|{wh}", {
            "inventory_key": f"{sku}|{wh}", "sku": sku, "warehouse": wh,
            "on_hand": on_hand, "reserved": reserved, "as_of": _ts(self.now)})

    def _shipment(self, ctx: dict[str, Any], status: str, estimated: float | None) -> None:
        self._emit("shipment_events", ctx["sid"], {
            "shipment_id": ctx["sid"], "order_id": ctx["oid"], "customer_id": ctx["cid"], "sku": ctx["sku"],
            "qty": ctx["qty"], "warehouse": ctx["wh"],
            "carrier": ctx["carrier"], "status": status,
            "estimated_delivery": None if estimated is None else _ts(estimated),
            "order_ts": _ts(ctx["order_ts"]), "promised_delivery_by": _ts(ctx["deliver_by"]),
            "event_ts": _ts(self.now)})

    # ---- handlers ------------------------------------------------------------------------------
    def _pick_product(self):
        weights = list(self._weights)
        if self.story.flash_active(self.now):
            for i, p in enumerate(self.ref.products):
                if p.sku == HERO_SKU:
                    weights[i] *= self.story.hero_boost
        return self.rng.choices(self.ref.products, weights=weights)[0]

    def _pick_warehouse(self, customer, sku: str) -> str:
        if sku == HERO_SKU and self.story.flash_active(self.now) and HERO_WAREHOUSE in self._warehouses:
            return HERO_WAREHOUSE
        local = [w.warehouse_id for w in self.ref.warehouses if w.region == customer.region]
        if local and self.rng.random() < 0.7:
            return local[0]
        return self.rng.choice(self.ref.warehouses).warehouse_id

    def _on_order(self, _: Any) -> None:
        ts = self.now
        self._push(ts + self.rng.expovariate(self.rate), "order", None)
        self._counter += 1
        oid = f"O-{self._tag}-{self._counter:06d}"
        customer = self.rng.choice(self.ref.customers)
        product = self._pick_product()
        wh_id = self._pick_warehouse(customer, product.sku)
        wh = self._warehouses[wh_id]
        qty = self.rng.choices((1, 2, 3), weights=(70, 22, 8))[0]
        channel = self.rng.choices([c for c, _ in CHANNELS], weights=[w for _, w in CHANNELS])[0]
        carrier = self.rng.choices(self.ref.carriers, weights=self._carrier_weights)[0]
        ship_by = ts + 1.5 * wh.handling_hours * HOUR
        deliver_by = ship_by + 36 * HOUR
        self._emit("orders", oid, {
            "order_id": oid, "customer_id": customer.customer_id, "sku": product.sku, "warehouse": wh_id,
            "qty": qty, "channel": channel, "unit_price": product.unit_price, "order_ts": _ts(ts),
            "promised_ship_by": _ts(ship_by), "promised_delivery_by": _ts(deliver_by)})
        ctx = {"sid": f"S-{oid[2:]}", "oid": oid, "cid": customer.customer_id, "sku": product.sku, "qty": qty, "wh": wh_id,
               "carrier": carrier.carrier_id, "transit": carrier.transit_hours, "order_ts": ts,
               "deliver_by": deliver_by, "backordered": False}
        key = (product.sku, wh_id)
        on_hand, reserved = self.stock[key]
        if on_hand - reserved >= qty:
            self.stock[key][1] += qty
            self._inventory(key)
            self._plan_shipment(ctx, (0.4, 0.9))
            self._maybe_restock(key)
        else:
            ctx["backordered"] = True
            self._backorders[key].append(ctx)
            self._shipment(ctx, "BACKORDERED", None)
            self._push(ts + BACKORDER_REFRESH_H * HOUR, "refresh", ctx)
            self._maybe_restock(key)

    def _plan_shipment(self, ctx: dict[str, Any], handling_factor: tuple[float, float]) -> None:
        handling = self._warehouses[ctx["wh"]].handling_hours
        ship_ts = self.now + handling * self.rng.uniform(*handling_factor) * HOUR
        self._shipment(ctx, "LABEL_CREATED", ship_ts + ctx["transit"] * HOUR)
        self._push(ship_ts, "ship", ctx)

    def _delay_hours(self, ctx: dict[str, Any]) -> float:
        carrier = self._carriers[ctx["carrier"]]
        probability, multiplier = carrier.delay_propensity, 1.0
        if (self.story.wave_active(self.now) and ctx["carrier"] == FLAKY_CARRIER
                and ctx["wh"] == FLAKY_WAREHOUSE):
            probability, multiplier = 0.9, 2.0
        if self.rng.random() < probability:
            return self.rng.uniform(0.5, 1.5) * carrier.transit_hours * multiplier
        return 0.0

    def _on_ship(self, ctx: dict[str, Any]) -> None:
        key = (ctx["sku"], ctx["wh"])
        self.stock[key][0] -= ctx["qty"]
        self.stock[key][1] -= ctx["qty"]
        self._inventory(key)
        transit = ctx["transit"] * HOUR
        base = self.now + transit
        delay = self._delay_hours(ctx)
        self._shipment(ctx, "SHIPPED", base)
        self._push(self.now + 0.4 * transit, "status", (ctx, "IN_TRANSIT", base))
        final = base
        if delay > 0:
            final = base + delay * HOUR
            self._push(self.now + 0.7 * transit, "status", (ctx, "DELAYED", final))
        self._push(final, "status", (ctx, "DELIVERED", final))

    def _on_status(self, payload: tuple[dict[str, Any], str, float]) -> None:
        ctx, status, estimated = payload
        self._shipment(ctx, status, estimated)

    def _maybe_restock(self, key: tuple[str, str]) -> None:
        if key in self._pending_restock or (self._hold_hero and key == self._hero_key):
            return
        on_hand, reserved = self.stock[key]
        if on_hand - reserved < LOW_STOCK_RATIO * self._initial[key]:
            self._pending_restock.add(key)
            self._push(self.now + self.rng.uniform(4, 8) * HOUR, "restock", key)

    def _on_restock(self, key: tuple[str, str]) -> None:
        self._pending_restock.discard(key)
        self._restock(key)

    def _on_hero_restock(self, _: Any) -> None:
        self._hold_hero = False
        self._restock(self._hero_key)

    def _restock(self, key: tuple[str, str]) -> None:
        self.stock[key][0] = self._initial[key] + self.stock[key][1]
        self._inventory(key)
        waiting = self._backorders[key]
        while waiting and self.stock[key][0] - self.stock[key][1] >= waiting[0]["qty"]:
            ctx = waiting.pop(0)
            ctx["backordered"] = False
            self.stock[key][1] += ctx["qty"]
            self._inventory(key)
            self._plan_shipment(ctx, (0.2, 0.5))

    def _on_backorder_refresh(self, ctx: dict[str, Any]) -> None:
        """Warehouse systems re-report open backorders, which lets stream processing see time passing."""
        if ctx["backordered"]:
            self._shipment(ctx, "BACKORDERED", None)
            self._push(self.now + BACKORDER_REFRESH_H * HOUR, "refresh", ctx)


# ---- publishers ----------------------------------------------------------------------------------
class Publisher(Protocol):
    def send(self, event: Event) -> None: ...
    def flush(self) -> None: ...
    def close(self) -> None: ...


class ListPublisher:
    """Collects events in memory (tests)."""

    def __init__(self) -> None:
        self.events: list[Event] = []

    def send(self, event: Event) -> None:
        self.events.append(event)

    def flush(self) -> None:
        return None

    def close(self) -> None:
        return None


class StdoutPublisher:
    """--dry-run: prints one JSON line per event instead of talking to Kafka."""

    def __init__(self, stream=None) -> None:
        self.stream = stream or sys.stdout

    def send(self, event: Event) -> None:
        self.stream.write(json.dumps({"topic": event.topic, "key": event.key, "value": event.value}) + "\n")

    def flush(self) -> None:
        self.stream.flush()

    def close(self) -> None:
        self.flush()


class KafkaPublisher:
    """JSON producer with delivery callbacks, back-pressure handling and a failure budget."""

    def __init__(self, bootstrap: str, security: dict[str, str] | None = None, max_errors: int = 20,
                 producer: Any = None) -> None:
        if producer is None:
            from confluent_kafka import Producer
            producer = Producer({
                "bootstrap.servers": bootstrap, "broker.address.family": "v4", "enable.idempotence": True,
                "linger.ms": 20, "compression.type": "lz4", "client.id": "streamhouse-datagen",
                **(security or {})})
        self._producer = producer
        self.max_errors = max_errors
        self.delivered = 0
        self.errors: list[str] = []

    def _on_delivery(self, err: Any, msg: Any) -> None:
        if err is not None:
            self.errors.append(str(err))
            log.error("delivery failed for %s: %s", msg.topic(), err)
        else:
            self.delivered += 1

    def _encode(self, event: Event) -> bytes:
        """Serialise the value of an event; the cloud profile overrides this with Avro."""
        return json.dumps(event.value, separators=(",", ":")).encode()

    def send(self, event: Event) -> None:
        if len(self.errors) > self.max_errors:
            raise ProducerError(f"too many delivery failures ({len(self.errors)}); last: {self.errors[-1]}")
        payload = self._encode(event)
        for attempt in range(50):
            try:
                self._producer.produce(event.topic, key=event.key.encode(), value=payload,
                                       on_delivery=self._on_delivery)
                break
            except BufferError:  # local queue full: let the client drain, then retry
                self._producer.poll(0.2)
        else:
            raise ProducerError(f"producer queue stayed full while sending to {event.topic}")
        self._producer.poll(0)

    def flush(self) -> None:
        remaining = self._producer.flush(30)
        if remaining:
            raise ProducerError(f"{remaining} messages were not delivered within 30 s")
        if self.errors:
            raise ProducerError(f"{len(self.errors)} delivery failures; last: {self.errors[-1]}")

    def close(self) -> None:
        self.flush()


# ---- drivers ------------------------------------------------------------------------------------
def run_history(sim: Simulator, publisher: Publisher, until: float) -> Counter:
    """Fast-forward the simulation to `until` (epoch seconds), publishing everything as it happens."""
    counts: Counter = Counter()
    for event in sim.iter_until(until):
        publisher.send(event)
        counts[event.topic] += 1
    publisher.flush()
    return counts


def run_live(sim: Simulator, publisher: Publisher, speed: float, duration: float | None,
             stop: threading.Event, clock: Callable[[], float] = time.monotonic,
             sleep: Callable[[float], None] | None = None) -> Counter:
    """Replay simulated time at `speed` x wall time until `duration` wall seconds pass or `stop` is set."""
    sleep = sleep or stop.wait
    counts: Counter = Counter()
    wall0, sim0 = clock(), sim.now
    last_report, last_phase = wall0, ""
    while not stop.is_set():
        elapsed = clock() - wall0
        if duration is not None and elapsed >= duration:
            break
        for event in sim.iter_until(sim0 + elapsed * speed):
            publisher.send(event)
            counts[event.topic] += 1
        phase = sim.story.phase(sim.now)
        if phase != last_phase:
            log.info("storyline phase: %s", phase)
            last_phase = phase
        if clock() - last_report >= 10:
            last_report = clock()
            log.info("published %s", dict(counts))
        sleep(TICK_SECONDS)
    publisher.flush()
    return counts


def build_simulator(ref: Reference, seed: int, history_days: float, rate: float, storyline: bool,
                    now: datetime | None = None) -> Simulator:
    now = now or datetime.now(UTC)
    start = now - timedelta(days=history_days) if history_days > 0 else now
    return Simulator(ref, seed=seed, start=start, rate_per_hour=rate, storyline=Storyline(enabled=storyline))


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    p = argparse.ArgumentParser(description="Publish synthetic Northwind Outfitters fulfilment events.")
    p.add_argument("--seed", type=int, default=42, help="random seed (same seed, same events)")
    p.add_argument("--speed", type=float, default=600.0, help="simulated seconds per wall second (live mode)")
    p.add_argument("--rate", type=float, default=40.0, help="orders per simulated hour")
    p.add_argument("--history", type=float, default=0.0, metavar="DAYS",
                   help="backfill DAYS of past orders and shipments before going live")
    p.add_argument("--duration", type=float, default=None, help="stop after this many wall seconds")
    p.add_argument("--no-live", action="store_true", help="only backfill history, then exit")
    p.add_argument("--no-storyline", action="store_true", help="skip the flash-sale and carrier-delay storyline")
    p.add_argument("--dry-run", action="store_true", help="print events as JSON lines; do not use Kafka")
    p.add_argument("--reset", action="store_true", help="re-create the Kafka topics first (drops all data)")
    p.add_argument("--from-db", action="store_true", help="read reference data from DATABASE_URL, not the built-ins")
    args = p.parse_args(argv)
    if args.speed <= 0 or args.rate <= 0 or args.history < 0:
        p.error("--speed and --rate must be positive and --history cannot be negative")
    return args


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    setup_logging()
    stop = threading.Event()
    for sig in (signal.SIGINT, signal.SIGTERM):
        signal.signal(sig, lambda *_: stop.set())
    try:
        if args.from_db:
            from streamhouse_retail.db import Database
            from streamhouse_retail.seed import load_reference
            db = Database(load_settings().database_url)
            try:
                ref = load_reference(db)
            finally:
                db.close()
        else:
            ref = default_reference()
        if args.dry_run:
            publisher: Publisher = StdoutPublisher()
        else:
            settings = load_settings()
            if args.reset and not settings.is_cloud:
                from streamhouse_retail.create_topics import ensure_topics
                ensure_topics(settings, recreate=True)
            if settings.is_cloud:
                from streamhouse_retail.avro_publisher import AvroKafkaPublisher
                publisher = AvroKafkaPublisher.from_settings(settings)
            else:
                publisher = KafkaPublisher(settings.kafka_bootstrap, settings.kafka_security)
        sim = build_simulator(ref, args.seed, args.history, args.rate, not args.no_storyline)
        try:
            counts = Counter()
            for event in sim.bootstrap():
                publisher.send(event)
                counts[event.topic] += 1
            if args.history > 0:
                log.info("backfilling %.1f days of history", args.history)
                counts += run_history(sim, publisher, datetime.now(UTC).timestamp())
                log.info("history done: %s", dict(counts))
            if not args.no_live and not stop.is_set():
                sim.start_storyline()
                log.info("going live at %sx; Ctrl-C to stop", args.speed)
                counts += run_live(sim, publisher, args.speed, args.duration, stop)
        finally:
            publisher.close()
        log.info("done: %s", dict(counts))
        return 0
    except StreamhouseError as exc:
        log.error("%s", exc)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
