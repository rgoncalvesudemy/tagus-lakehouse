"""
Tagus Coffee Co. - synthetic dataset generator for the course
"Data Engineering with Databricks: From Zero to Hero".

Pure standard library, so it runs on Databricks serverless (Free Edition)
and on a laptop.

Layout written under BASE_PATH (e.g. /Volumes/tagus/raw/landing):

    stores/stores.csv                         static reference data
    products/products.csv                     static reference data
    customers/customers_YYYY-MM-DD.csv        weekly full snapshots (Mondays)
    orders/YYYY/MM/DD/orders_YYYY-MM-DD.json  daily JSON Lines, nested items

Usage in a Databricks notebook (the file sits next to the notebook in the
course Git folder, so it can be imported; 00_setup does the backfill):

    from generate_tagus_data import backfill, drop_next_day
    backfill("/Volumes/tagus/raw/landing", start="2026-01-01", days=60)
    drop_next_day("/Volumes/tagus/raw/landing")   # simulate a new daily file

Usage locally:

    python generate_tagus_data.py ./landing --start 2026-01-01 --days 60
    python generate_tagus_data.py ./landing --next-day

The data is deterministic for a given seed and date, so every student gets
the same rows. Data-quality problems are injected on purpose; see
DIRTY_DATA_RATES and the course notes for the full list.
"""

import csv
import json
import os
import random
from datetime import date, datetime, timedelta

SEED = 42

# Share of records that get each data-quality problem.
DIRTY_DATA_RATES = {
    "duplicate_order": 0.010,      # same order sent twice
    "eu_timestamp": 0.008,         # "dd/MM/yyyy HH:mm" instead of ISO 8601
    "late_arrival": 0.004,         # order from the previous day lands today
    "status_case": 0.030,          # "Completed", "COMPLETED", " completed "
    "bad_quantity": 0.004,         # quantity <= 0
    "unknown_product": 0.003,      # product_id not in products.csv
    "currency_variant": 0.020,     # "eur", "€", null instead of "EUR"
    "email_messy": 0.060,          # upper case / surrounding spaces
    "country_variant": 0.080,      # "PT", "portugal", null
    "bad_birth_date": 0.010,       # 1900-01-01 or a future date
}

STORES = [
    # store_id, store_name, city, country, store_type, opened_date
    ("S00", "Tagus Online", None, None, "online", "2021-03-01"),
    ("S01", "Lisboa Baixa", "Lisboa", "Portugal", "street", "2018-05-12"),
    ("S02", "Lisboa Parque das Nacoes", "Lisboa", "Portugal", "mall", "2019-02-20"),
    ("S03", "Porto Ribeira", "Porto", "Portugal", "street", "2018-11-03"),
    ("S04", "Porto Boavista", "Porto", "Portugal", "office", "2020-09-15"),
    ("S05", "Coimbra Universidade", "Coimbra", "Portugal", "campus", "2019-10-01"),
    ("S06", "Braga Centro", "Braga", "Portugal", "street", "2021-06-18"),
    ("S07", "Faro Marina", "Faro", "Portugal", "street", "2022-04-09"),
    ("S08", "Aeroporto Lisboa T1", "Lisboa", "Portugal", "airport", "2022-07-01"),
    ("S09", "Madrid Sol", "Madrid", "Spain", "street", "2023-03-14"),
    ("S10", "Madrid Castellana", "Madrid", "Spain", "office", "2023-09-25"),
    ("S11", "Sevilla Triana", "Sevilla", "Spain", "street", "2024-05-02"),
    ("S12", "Barcelona Gracia", "Barcelona", "Spain", "street", "2025-01-20"),
]

# product_id, name, category, size, unit_price (EUR), is_active
PRODUCTS = [
    ("P001", "Espresso", "coffee", "single", 1.10, True),
    ("P002", "Double Espresso", "coffee", "double", 1.80, True),
    ("P003", "Americano", "coffee", "regular", 2.20, True),
    ("P004", "Cappuccino", "coffee", "regular", 2.90, True),
    ("P005", "Cappuccino", "coffee", "large", 3.50, True),
    ("P006", "Latte", "coffee", "regular", 3.10, True),
    ("P007", "Latte", "coffee", "large", 3.70, True),
    ("P008", "Flat White", "coffee", "regular", 3.30, True),
    ("P009", "Galao", "coffee", "regular", 1.90, True),
    ("P010", "Mocha", "coffee", "regular", 3.60, True),
    ("P011", "Iced Latte", "cold drinks", "large", 3.90, True),
    ("P012", "Cold Brew", "cold drinks", "regular", 3.50, True),
    ("P013", "Iced Tea Peach", "cold drinks", "regular", 2.80, True),
    ("P014", "Fresh Orange Juice", "cold drinks", "regular", 3.20, True),
    ("P015", "Sparkling Water", "cold drinks", "single", 1.50, True),
    ("P016", "Green Tea", "tea", "regular", 2.40, True),
    ("P017", "Chai Latte", "tea", "regular", 3.40, True),
    ("P018", "Earl Grey", "tea", "regular", 2.40, True),
    ("P019", "Pastel de Nata", "pastry", "single", 1.40, True),
    ("P020", "Croissant", "pastry", "single", 1.60, True),
    ("P021", "Pain au Chocolat", "pastry", "single", 1.90, True),
    ("P022", "Bola de Berlim", "pastry", "single", 1.70, True),
    ("P023", "Banana Bread", "pastry", "slice", 2.60, True),
    ("P024", "Blueberry Muffin", "pastry", "single", 2.40, True),
    ("P025", "Cheesecake", "dessert", "slice", 3.80, True),
    ("P026", "Chocolate Brownie", "dessert", "single", 2.70, True),
    ("P027", "Tosta Mista", "food", "single", 3.90, True),
    ("P028", "Avocado Toast", "food", "single", 6.50, True),
    ("P029", "Chicken Wrap", "food", "single", 6.90, True),
    ("P030", "Caesar Salad", "food", "regular", 8.50, True),
    ("P031", "Granola Bowl", "food", "regular", 5.40, True),
    ("P032", "Quiche Lorraine", "food", "slice", 4.80, True),
    ("P033", "Coffee Beans House Blend 250g", "retail", "250g", 8.90, True),
    ("P034", "Coffee Beans Ethiopia 250g", "retail", "250g", 11.50, True),
    ("P035", "Ground Coffee Decaf 250g", "retail", "250g", 9.50, True),
    ("P036", "Reusable Cup", "merchandise", "single", 12.00, True),
    ("P037", "Tagus Mug", "merchandise", "single", 9.00, True),
    ("P038", "Pumpkin Spice Latte", "coffee", "regular", 4.20, False),
    ("P039", "Gingerbread Cookie", None, "single", 1.80, True),   # null category on purpose
    ("P040", "Oat Milk Upgrade", "extras", "single", 0.50, True),
]

# Relative popularity per product (used as sampling weights).
PRODUCT_WEIGHTS = {
    "P001": 30, "P002": 8, "P003": 10, "P004": 14, "P005": 6, "P006": 12,
    "P007": 6, "P008": 7, "P009": 12, "P010": 4, "P011": 6, "P012": 4,
    "P013": 3, "P014": 5, "P015": 4, "P016": 3, "P017": 3, "P018": 2,
    "P019": 25, "P020": 10, "P021": 6, "P022": 4, "P023": 4, "P024": 4,
    "P025": 3, "P026": 3, "P027": 6, "P028": 3, "P029": 3, "P030": 2,
    "P031": 2, "P032": 2, "P033": 1, "P034": 1, "P035": 1, "P036": 1,
    "P037": 1, "P038": 0, "P039": 2, "P040": 6,
}

# Orders per day per store type (weekday base).
STORE_DAILY_ORDERS = {
    "online": 70, "street": 85, "mall": 75, "office": 70,
    "campus": 60, "airport": 120,
}

FIRST_NAMES = [
    "Ana", "Beatriz", "Carolina", "Daniela", "Ines", "Joana", "Leonor", "Maria",
    "Mariana", "Rita", "Sofia", "Teresa", "Lucia", "Carmen", "Elena", "Paula",
    "Andre", "Bruno", "Diogo", "Duarte", "Francisco", "Goncalo", "Joao", "Miguel",
    "Pedro", "Rafael", "Ricardo", "Tiago", "Tomas", "Javier", "Pablo", "Sergio",
]
LAST_NAMES = [
    "Silva", "Santos", "Ferreira", "Pereira", "Oliveira", "Costa", "Rodrigues",
    "Martins", "Sousa", "Fernandes", "Goncalves", "Gomes", "Lopes", "Marques",
    "Almeida", "Ribeiro", "Garcia", "Martinez", "Lopez", "Sanchez", "Romero",
]
EMAIL_DOMAINS = ["gmail.com", "hotmail.com", "outlook.com", "sapo.pt", "yahoo.es"]
LOYALTY_TIERS = ["none", "bronze", "silver", "gold"]

INITIAL_CUSTOMERS = 2000
NEW_CUSTOMERS_PER_DAY = 12


# ---------------------------------------------------------------- helpers

def _rng(*parts):
    """Deterministic RNG per (seed, parts) so reruns give identical files."""
    return random.Random("|".join(str(p) for p in (SEED,) + parts))


def _write_text(path, text):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "w", encoding="utf-8", newline="") as f:
        f.write(text)


def _write_csv(path, header, rows):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "w", encoding="utf-8", newline="") as f:
        w = csv.writer(f)
        w.writerow(header)
        for r in rows:
            w.writerow(["" if v is None else v for v in r])


def _orders_path(base, d):
    return os.path.join(base, "orders", f"{d:%Y}", f"{d:%m}", f"{d:%d}",
                        f"orders_{d:%Y-%m-%d}.json")


# ---------------------------------------------------------- reference data

def write_reference_data(base):
    _write_csv(os.path.join(base, "stores", "stores.csv"),
               ["store_id", "store_name", "city", "country", "store_type", "opened_date"],
               STORES)
    _write_csv(os.path.join(base, "products", "products.csv"),
               ["product_id", "product_name", "category", "size", "unit_price", "is_active"],
               [(p[0], p[1], p[2], p[3], f"{p[4]:.2f}", str(p[5]).lower()) for p in PRODUCTS])


# --------------------------------------------------------------- customers

def _make_customer(cid, signup):
    r = _rng("customer", cid)
    first, last = r.choice(FIRST_NAMES), r.choice(LAST_NAMES)
    spain = r.random() < 0.25
    country = "Spain" if spain else "Portugal"
    city = r.choice(["Madrid", "Sevilla", "Barcelona"] if spain
                    else ["Lisboa", "Porto", "Coimbra", "Braga", "Faro"])
    email = f"{first}.{last}{r.randint(1, 999)}@{r.choice(EMAIL_DOMAINS)}".lower()
    birth = date(r.randint(1955, 2007), r.randint(1, 12), r.randint(1, 28))
    return {
        "customer_id": f"C{cid:06d}", "first_name": first, "last_name": last,
        "email": email, "city": city, "country": country,
        "birth_date": birth.isoformat(), "loyalty_tier": r.choice(LOYALTY_TIERS[:3]),
        "signup_date": signup.isoformat(),
    }


def _customer_count_on(d, start):
    return INITIAL_CUSTOMERS + NEW_CUSTOMERS_PER_DAY * max((d - start).days, 0)


def _customer_on(cid, d, start):
    """Customer as it looks on date d: some get a new tier or city over time."""
    signup = start - timedelta(days=1 + cid % 900) if cid <= INITIAL_CUSTOMERS \
        else start + timedelta(days=(cid - INITIAL_CUSTOMERS - 1) // NEW_CUSTOMERS_PER_DAY)
    c = _make_customer(cid, signup)
    updated = signup
    r = _rng("customer-change", cid)
    change_day = start + timedelta(days=r.randint(5, 120))
    if r.random() < 0.15 and d >= change_day:          # tier upgrade
        c["loyalty_tier"] = LOYALTY_TIERS[min(LOYALTY_TIERS.index(c["loyalty_tier"]) + 1, 3)]
        updated = change_day
    if r.random() < 0.05 and d >= change_day:          # moved city
        c["city"] = "Porto" if c["city"] != "Porto" else "Lisboa"
        c["country"] = "Portugal"
        updated = change_day
    c["updated_at"] = datetime.combine(updated, datetime.min.time()).isoformat()
    return c


def _dirty_customer(c, r):
    if r.random() < DIRTY_DATA_RATES["email_messy"]:
        c["email"] = r.choice([c["email"].upper(), f"  {c['email']} ",
                               c["email"].capitalize()])
    if r.random() < DIRTY_DATA_RATES["country_variant"]:
        short = "PT" if c["country"] == "Portugal" else "ES"
        c["country"] = r.choice([short, c["country"].lower(), None])
    if r.random() < DIRTY_DATA_RATES["bad_birth_date"]:
        c["birth_date"] = r.choice(["1900-01-01", "2031-05-17", ""])
    return c


def write_customer_snapshot(base, d, start):
    n = _customer_count_on(d, start)
    rows = []
    for cid in range(1, n + 1):
        c = _customer_on(cid, d, start)
        c = _dirty_customer(c, _rng("customer-dirty", cid))  # stable per customer
        rows.append(c)
        if _rng("customer-dup", cid, d).random() < 0.004:    # duplicated row in snapshot
            rows.append(dict(c))
    header = ["customer_id", "first_name", "last_name", "email", "city", "country",
              "birth_date", "loyalty_tier", "signup_date", "updated_at"]
    _write_csv(os.path.join(base, "customers", f"customers_{d:%Y-%m-%d}.csv"),
               header, [[row[h] for h in header] for row in rows])
    return len(rows)


# ------------------------------------------------------------------ orders

def _hour_weight(store_type, h):
    if store_type == "online":
        return {7: 2, 8: 4, 9: 5, 10: 5, 11: 5, 12: 6, 13: 6, 14: 5, 15: 5,
                16: 5, 17: 5, 18: 5, 19: 6, 20: 6, 21: 5, 22: 3}.get(h, 0)
    if store_type == "airport":
        return {6: 6, 7: 8, 8: 8, 9: 7, 10: 6, 11: 6, 12: 7, 13: 7, 14: 6,
                15: 6, 16: 6, 17: 6, 18: 6, 19: 5, 20: 4, 21: 3}.get(h, 0)
    return {7: 6, 8: 10, 9: 8, 10: 6, 11: 5, 12: 7, 13: 8, 14: 6, 15: 5,
            16: 6, 17: 6, 18: 4, 19: 2}.get(h, 0)


def _day_factor(d, store_type):
    weekend = d.weekday() >= 5
    if store_type in ("office", "campus"):
        return 0.25 if weekend else 1.0
    if store_type in ("street", "mall"):
        return 1.25 if weekend else 1.0
    return 1.0


def _make_order(d, store, seq, start, r):
    store_id, _, _, _, store_type, _ = store
    hours = list(range(24))
    weights = [_hour_weight(store_type, h) for h in hours]
    ts = datetime.combine(d, datetime.min.time()) + timedelta(
        hours=r.choices(hours, weights)[0], minutes=r.randint(0, 59), seconds=r.randint(0, 59))

    channel = r.choice(["web", "app"]) if store_type == "online" else \
        ("app" if r.random() < 0.08 else "store")
    walk_in = channel == "store" and r.random() < 0.45
    customer_id = None if walk_in else \
        f"C{r.randint(1, _customer_count_on(d, start)):06d}"

    pids = list(PRODUCT_WEIGHTS)
    pw = [PRODUCT_WEIGHTS[p] for p in pids]
    price = {p[0]: p[4] for p in PRODUCTS}
    items = []
    for pid in set(r.choices(pids, pw, k=r.choices([1, 2, 3, 4, 5], [45, 30, 15, 7, 3])[0])):
        qty = r.choices([1, 2, 3], [80, 16, 4])[0]
        items.append({"product_id": pid, "quantity": qty, "unit_price": price[pid]})

    if r.random() < DIRTY_DATA_RATES["bad_quantity"]:
        items[0]["quantity"] = r.choice([0, -1])
    if r.random() < DIRTY_DATA_RATES["unknown_product"]:
        items.append({"product_id": "P999", "quantity": 1, "unit_price": 2.00})

    status = r.choices(["completed", "cancelled", "refunded"], [94, 4, 2])[0]
    if r.random() < DIRTY_DATA_RATES["status_case"]:
        status = r.choice([status.capitalize(), status.upper(), f" {status} "])

    currency = "EUR"
    if r.random() < DIRTY_DATA_RATES["currency_variant"]:
        currency = r.choice(["eur", "€", None])

    method = r.choices(["card", "mbway", "cash", "paypal"],
                       [50, 25, 20, 5] if channel == "store" else [55, 30, 0, 15])[0]

    order_ts = ts.isoformat()
    if r.random() < DIRTY_DATA_RATES["eu_timestamp"]:
        order_ts = ts.strftime("%d/%m/%Y %H:%M")

    return {
        "order_id": f"O{d:%Y%m%d}{store_id[1:]}{seq:05d}",
        "order_ts": order_ts,
        "store_id": store_id,
        "customer_id": customer_id,
        "channel": channel,
        "status": status,
        "payment": {"method": method, "currency": currency},
        "items": items,
    }


def _orders_for_day(d, start):
    orders = []
    for store in STORES:
        store_type = store[4]
        if date.fromisoformat(store[5]) > d:
            continue
        r = _rng("orders", store[0], d)
        n = int(STORE_DAILY_ORDERS[store_type] * _day_factor(d, store_type)
                * r.uniform(0.85, 1.15))
        orders.extend(_make_order(d, store, i, start, r) for i in range(1, n + 1))
    return orders


def write_orders_for_day(base, d, start):
    r = _rng("orders-dirty", d)
    orders = _orders_for_day(d, start)
    out = list(orders)
    # duplicates: the same order re-sent later in the file
    out += [dict(o) for o in orders if r.random() < DIRTY_DATA_RATES["duplicate_order"]]
    # late arrivals: a few of yesterday's orders only show up in today's file
    if d > start:
        late = [o for o in _orders_for_day(d - timedelta(days=1), start)
                if _rng("late", o["order_id"]).random() < DIRTY_DATA_RATES["late_arrival"]]
        out += late
    # and those late ones are missing from yesterday's file (see _skip_late)
    out = [o for o in out if not _is_late_for(o, d)]
    r.shuffle(out)
    _write_text(_orders_path(base, d),
                "\n".join(json.dumps(o, ensure_ascii=False) for o in out) + "\n")
    return len(out)


def _is_late_for(order, file_day):
    """True if this order belongs to file_day but is delivered the next day."""
    order_day = datetime.strptime(order["order_id"][1:9], "%Y%m%d").date()
    return order_day == file_day and \
        _rng("late", order["order_id"]).random() < DIRTY_DATA_RATES["late_arrival"]


# ---------------------------------------------------------------- public API

def generate_day(base, d, start):
    """Write the files for one day. Customer snapshots land on Mondays (and day 1)."""
    n_orders = write_orders_for_day(base, d, start)
    n_customers = None
    if d == start or d.weekday() == 0:
        n_customers = write_customer_snapshot(base, d, start)
    return n_orders, n_customers


def backfill(base, start="2026-01-01", days=60):
    """Write reference data plus `days` days of orders starting at `start`."""
    start_d = date.fromisoformat(start)
    write_reference_data(base)
    _write_text(os.path.join(base, "_start_date.txt"), start)
    total = 0
    for i in range(days):
        n, _ = generate_day(base, start_d + timedelta(days=i), start_d)
        total += n
    print(f"Wrote {days} days of orders ({total:,} order records) to {base}")
    return total


def drop_next_day(base):
    """Find the latest orders file and write the following day. Use it to
    trigger Auto Loader, a pipeline update or a file-arrival job."""
    start = date.fromisoformat(open(os.path.join(base, "_start_date.txt")).read().strip())
    d = start
    while os.path.exists(_orders_path(base, d)):
        d += timedelta(days=1)
    n, c = generate_day(base, d, start)
    msg = f"Dropped orders for {d} ({n:,} records)"
    if c:
        msg += f" and a customer snapshot ({c:,} rows)"
    print(msg)
    return d


if __name__ == "__main__":
    import argparse
    p = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    p.add_argument("base_path")
    p.add_argument("--start", default="2026-01-01")
    p.add_argument("--days", type=int, default=60)
    p.add_argument("--next-day", action="store_true")
    a = p.parse_args()
    if a.next_day:
        drop_next_day(a.base_path)
    else:
        backfill(a.base_path, a.start, a.days)
