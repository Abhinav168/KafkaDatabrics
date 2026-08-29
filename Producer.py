#!/usr/bin/env python3
"""
producer.py — Event simulator for Spice Route Kitchens.

Publishes JSON events to two Kafka topics on localhost:9092:
  - qsr.orders    (key: order_id)
  - qsr.payments  (key: order_id)

Runs forever at ~--rate orders/second until interrupted (Ctrl+C).

Flags (see Assignment_watermark.md, Part 3, §6.2):
  --rate N                 ~N orders/second (default 2)
  --late-pct P             P%% of orders carry order_ts backdated 20-90s
  --very-late-pct P        P%% of orders carry order_ts backdated 10-30min
  --dup-pct P               P%% of orders are re-sent verbatim a few seconds later
  --burst                   every ~3 minutes, a 20s spike at 10x base rate
  --unpaid-pct P             P%% of orders get no payment event
  --payment-delay-max S       payments lag their order by 5-S seconds (default 120)

IMPORTANT: --late-pct / --very-late-pct backdate order_ts *in the payload*.
The message is still sent "now" on the wire — that's what makes it late
arrival in event time. Do not delay the actual send.
"""

import argparse
import csv
import heapq
import json
import random
import time
import uuid
from datetime import datetime, timedelta, timezone

from confluent_kafka import Producer

IST = timezone(timedelta(hours=5, minutes=30))

CHANNELS = ["DINE_IN", "TAKEAWAY", "DELIVERY", "DRIVE_THRU"]
PAYMENT_METHODS = ["UPI", "CARD", "CASH", "WALLET"]

ORDERS_TOPIC = "qsr.orders"
PAYMENTS_TOPIC = "qsr.payments"


# --------------------------------------------------------------------------
# Reference data
# --------------------------------------------------------------------------

def load_stores(path):
    with open(path, newline="") as f:
        stores = [row["store_id"] for row in csv.DictReader(f)]
    if not stores:
        raise SystemExit(f"No stores found in {path}")
    return stores


def load_menu_items(path):
    with open(path, newline="") as f:
        items = [
            {"item_id": row["item_id"], "price": float(row["base_price"])}
            for row in csv.DictReader(f)
        ]
    if not items:
        raise SystemExit(f"No menu items found in {path}")
    return items


# --------------------------------------------------------------------------
# Event construction
# --------------------------------------------------------------------------

_order_seq = 0


def next_order_id(now):
    global _order_seq
    _order_seq += 1
    return f"ORD-{now.strftime('%Y%m%d')}-{_order_seq:06d}"


def make_order(stores, menu_items, order_ts):
    order_id = next_order_id(order_ts)
    store_id = random.choice(stores)
    channel = random.choice(CHANNELS)
    payment_method = random.choice(PAYMENT_METHODS)

    n_lines = random.randint(1, 4)
    chosen = random.sample(menu_items, k=min(n_lines, len(menu_items)))
    lines, total = [], 0.0
    for item in chosen:
        qty = random.randint(1, 3)
        unit_price = item["price"]
        lines.append({"item_id": item["item_id"], "qty": qty, "unit_price": unit_price})
        total += qty * unit_price

    return {
        "order_id": order_id,
        "store_id": store_id,
        "channel": channel,
        "payment_method": payment_method,
        "order_ts": order_ts.isoformat(timespec="milliseconds"),
        "currency": "INR",
        "order_total": round(total, 2),
        "items": lines,
    }


def make_payment(order, payment_ts):
    return {
        "payment_id": f"PAY-{uuid.uuid4().hex[:6]}",
        "order_id": order["order_id"],
        "payment_ts": payment_ts.isoformat(timespec="milliseconds"),
        "status": "SUCCESS",
        "amount": order["order_total"],
        "method": order["payment_method"],
    }


# --------------------------------------------------------------------------
# Kafka delivery
# --------------------------------------------------------------------------

def delivery_report(err, msg):
    if err is not None:
        print(f"[ERROR] delivery failed: {err}")


def send(producer, topic, key, payload):
    producer.produce(
        topic,
        key=key.encode("utf-8"),
        value=json.dumps(payload).encode("utf-8"),
        callback=delivery_report,
    )
    producer.poll(0)


# --------------------------------------------------------------------------
# Main loop
# --------------------------------------------------------------------------

def main():
    ap = argparse.ArgumentParser(description="Spice Route Kitchens event simulator")
    ap.add_argument("--bootstrap-servers", default="localhost:9092")
    ap.add_argument("--stores-csv", default="data/stores.csv")
    ap.add_argument("--menu-csv", default="data/menu_items.csv")
    ap.add_argument("--rate", type=float, default=2.0, help="~orders/second (base rate)")
    ap.add_argument("--late-pct", type=float, default=0.0, help="%% backdated 20-90s")
    ap.add_argument("--very-late-pct", type=float, default=0.0, help="%% backdated 10-30min")
    ap.add_argument("--dup-pct", type=float, default=0.0, help="%% resent verbatim a few seconds later")
    ap.add_argument("--burst", action="store_true", help="periodic 10x traffic spikes")
    ap.add_argument("--unpaid-pct", type=float, default=0.0, help="%% of orders with no payment event")
    ap.add_argument("--payment-delay-max", type=float, default=120.0,
                     help="max payment lag in seconds; actual lag is 5..this (default 120)")
    args = ap.parse_args()

    stores = load_stores(args.stores_csv)
    menu_items = load_menu_items(args.menu_csv)
    producer = Producer({"bootstrap.servers": args.bootstrap_servers})

    # Min-heap of (fire_at_epoch, seq, kind, payload) for delayed sends.
    # kind is "payment" or "dup".
    pending = []
    seq_counter = 0

    BURST_PERIOD = 180.0    # every ~3 minutes
    BURST_DURATION = 20.0   # 20-second spike
    BURST_MULTIPLIER = 10.0

    start = time.monotonic()
    orders_sent = payments_sent = dups_sent = 0

    print(f"[producer] starting. rate={args.rate}/s burst={args.burst} "
          f"late-pct={args.late_pct} very-late-pct={args.very_late_pct} "
          f"dup-pct={args.dup_pct} unpaid-pct={args.unpaid_pct} "
          f"payment-delay-max={args.payment_delay_max}")
    print(f"[producer] {len(stores)} stores, {len(menu_items)} menu items loaded. "
          f"Ctrl+C to stop.")

    try:
        while True:
            elapsed = time.monotonic() - start

            # current effective rate (base or burst spike)
            current_rate = args.rate
            if args.burst and (elapsed % BURST_PERIOD) < BURST_DURATION:
                current_rate = args.rate * BURST_MULTIPLIER
            interval = 1.0 / current_rate if current_rate > 0 else 1.0

            # fire any due scheduled sends (delayed payments / dup resends)
            now_epoch = time.time()
            while pending and pending[0][0] <= now_epoch:
                _, _, kind, payload = heapq.heappop(pending)
                if kind == "payment":
                    send(producer, PAYMENTS_TOPIC, payload["order_id"], payload)
                    payments_sent += 1
                else:  # dup
                    send(producer, ORDERS_TOPIC, payload["order_id"], payload)
                    dups_sent += 1

            # emit a new order
            now_wall = datetime.now(IST)
            order_ts = now_wall
            roll = random.random() * 100
            if roll < args.late_pct:
                order_ts = now_wall - timedelta(seconds=random.uniform(20, 90))
            elif roll < args.late_pct + args.very_late_pct:
                order_ts = now_wall - timedelta(minutes=random.uniform(10, 30))

            order = make_order(stores, menu_items, order_ts)
            send(producer, ORDERS_TOPIC, order["order_id"], order)
            orders_sent += 1

            # schedule an application-level duplicate (verbatim, a few seconds later)
            if random.random() * 100 < args.dup_pct:
                fire_at = time.time() + random.uniform(3, 8)
                seq_counter += 1
                heapq.heappush(pending, (fire_at, seq_counter, "dup", order))

            # schedule the payment, unless this order is deliberately unpaid
            if random.random() * 100 >= args.unpaid_pct:
                delay = random.uniform(5, max(5.0, args.payment_delay_max))
                payment_ts = now_wall + timedelta(seconds=delay)  # event time
                payment = make_payment(order, payment_ts)
                fire_at = time.time() + delay  # wall-clock send time
                seq_counter += 1
                heapq.heappush(pending, (fire_at, seq_counter, "payment", payment))

            if orders_sent % 25 == 0:
                producer.flush(0)
                print(f"[producer] orders={orders_sent} payments={payments_sent} "
                      f"dups={dups_sent} pending={len(pending)} rate={current_rate:.1f}/s")

            time.sleep(interval)

    except KeyboardInterrupt:
        print("\n[producer] shutting down, flushing remaining scheduled events...")
        while pending:
            _, _, kind, payload = heapq.heappop(pending)
            topic = PAYMENTS_TOPIC if kind == "payment" else ORDERS_TOPIC
            send(producer, topic, payload["order_id"], payload)
            if kind == "payment":
                payments_sent += 1
            else:
                dups_sent += 1
        producer.flush(10)
        print(f"[producer] done. orders={orders_sent} payments={payments_sent} dups={dups_sent}")


if __name__ == "__main__":
    main()