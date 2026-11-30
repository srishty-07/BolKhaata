"""Deterministic ledger logic: balances, seed data, hisab summaries."""
import uuid
from datetime import datetime, timedelta, timezone
from zoneinfo import ZoneInfo

IST = ZoneInfo("Asia/Kolkata")

TXN_TYPES = {
    "CUSTOMER_UDHAAR": {"party_type": "customer", "sign": 1, "modes": ["CREDIT"]},
    "CUSTOMER_PAYMENT": {"party_type": "customer", "sign": -1, "modes": ["CASH", "UPI"]},
    "SUPPLIER_PURCHASE": {"party_type": "supplier", "sign": 1, "modes": ["CREDIT"]},
    "SUPPLIER_PAYMENT": {"party_type": "supplier", "sign": -1, "modes": ["CASH", "UPI"]},
}


def now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def to_paise(amount: float) -> int:
    return int(round(amount * 100))


def signed_paise(txn: dict) -> int:
    if txn.get("status") != "CONFIRMED":
        return 0
    return TXN_TYPES[txn["txn_type"]]["sign"] * txn["amount_paise"]


async def party_balance_paise(db, party_id: str) -> int:
    total = 0
    async for t in db.transactions.find({"party_id": party_id, "status": "CONFIRMED"}, {"_id": 0}):
        total += signed_paise(t)
    return total


async def all_balances(db) -> dict:
    pipeline = [
        {"$match": {"status": "CONFIRMED"}},
        {"$group": {
            "_id": "$party_id",
            "bal": {"$sum": {"$cond": [{"$in": ["$txn_type", ["CUSTOMER_UDHAAR", "SUPPLIER_PURCHASE"]]},
                                       "$amount_paise", {"$multiply": ["$amount_paise", -1]}]}},
            "last": {"$max": "$created_at"},
        }},
    ]
    out = {}
    async for row in db.transactions.aggregate(pipeline):
        out[row["_id"]] = {"balance_paise": row["bal"], "last": row["last"]}
    return out


def public_txn(t: dict) -> dict:
    d = {k: v for k, v in t.items() if k not in ("_id", "amount_paise")}
    d["amount"] = t["amount_paise"] / 100
    return d


def ist_range(period: str, date_str: str):
    if period == "month":
        y, m = map(int, date_str[:7].split("-"))
        start = datetime(y, m, 1, tzinfo=IST)
        end = datetime(y + (m // 12), (m % 12) + 1, 1, tzinfo=IST)
    else:
        y, m, d = map(int, date_str[:10].split("-"))
        start = datetime(y, m, d, tzinfo=IST)
        end = start + timedelta(days=1)
    return start.astimezone(timezone.utc).isoformat(), end.astimezone(timezone.utc).isoformat()


def summarize(txns: list) -> dict:
    s = {
        "credit_given": 0, "payments_received": 0, "received_cash": 0, "received_upi": 0,
        "supplier_purchases": 0, "supplier_payouts": 0, "paid_cash": 0, "paid_upi": 0,
        "count": 0, "voided": 0,
    }
    for t in txns:
        if t["status"] != "CONFIRMED":
            s["voided"] += 1
            continue
        s["count"] += 1
        a, typ, mode = t["amount_paise"], t["txn_type"], t["mode"]
        if typ == "CUSTOMER_UDHAAR":
            s["credit_given"] += a
        elif typ == "CUSTOMER_PAYMENT":
            s["payments_received"] += a
            s["received_cash" if mode == "CASH" else "received_upi"] += a
        elif typ == "SUPPLIER_PURCHASE":
            s["supplier_purchases"] += a
        elif typ == "SUPPLIER_PAYMENT":
            s["supplier_payouts"] += a
            s["paid_cash" if mode == "CASH" else "paid_upi"] += a
    s["net_cash"] = s["received_cash"] - s["paid_cash"]
    s["net_upi"] = s["received_upi"] - s["paid_upi"]
    return {k: (v / 100 if k not in ("count", "voided") else v) for k, v in s.items()}


SEED_PARTIES = [
    ("p_ramesh", "Ramesh Sharma", "customer", ["रमेश शर्मा", "रमेश"]),
    ("p_sunita", "Sunita", "customer", ["सुनीता"]),
    ("p_amit", "Amit Verma", "customer", ["अमित वर्मा", "अमित"]),
    ("p_priya", "Priya Gupta", "customer", ["प्रिया गुप्ता", "प्रिया"]),
    ("p_mahavir", "Mahavir Traders", "supplier", ["महावीर ट्रेडर्स", "महावीर"]),
    ("p_gupta", "Gupta Distributors", "supplier", ["गुप्ता डिस्ट्रीब्यूटर्स"]),
    ("p_sharmaw", "Sharma Wholesale", "supplier", ["शर्मा होलसेल"]),
]

# (party_id, txn_type, amount, mode, note, days_ago, hour)
SEED_TXNS = [
    ("p_ramesh", "CUSTOMER_UDHAAR", 1000, "CREDIT", "Mahine ka ration", 12, 10),
    ("p_ramesh", "CUSTOMER_PAYMENT", 150, "CASH", "", 6, 18),
    ("p_ramesh", "CUSTOMER_UDHAAR", 500, "CREDIT", "Atta 5 kg, tel", 2, 11),
    ("p_sunita", "CUSTOMER_UDHAAR", 1200, "CREDIT", "Dal, chawal, masale", 4, 17),
    ("p_amit", "CUSTOMER_UDHAAR", 1300, "CREDIT", "Doodh aur bread (15 din)", 9, 9),
    ("p_amit", "CUSTOMER_PAYMENT", 500, "UPI", "", 0, 9),
    ("p_priya", "CUSTOMER_UDHAAR", 2500, "CREDIT", "Monthly grocery", 7, 19),
    ("p_mahavir", "SUPPLIER_PURCHASE", 20000, "CREDIT", "Chini 2 bori, chai patti", 15, 12),
    ("p_mahavir", "SUPPLIER_PAYMENT", 3000, "CASH", "", 8, 15),
    ("p_gupta", "SUPPLIER_PURCHASE", 8500, "CREDIT", "Biscuit aur namkeen stock", 5, 13),
    ("p_sharmaw", "SUPPLIER_PURCHASE", 15000, "CREDIT", "Atta, tel, sabun", 10, 11),
    ("p_sharmaw", "SUPPLIER_PAYMENT", 3000, "UPI", "", 3, 16),
]


async def seed(db, force: bool = False) -> None:
    if not force and await db.parties.count_documents({}) > 0:
        return
    created = now_iso()
    batch = str(uuid.uuid4())
    for coll in ("parties", "transactions"):
        old = await db[coll].find({}, {"_id": 0}).to_list(100000)
        if old:
            await db[f"{coll}_archive"].insert_many([{**d, "archived_at": created, "reset_batch": batch} for d in old])
            await db[coll].delete_many({"id": {"$in": [d["id"] for d in old]}})
    await db.parties.insert_many([
        {"id": pid, "name": name, "party_type": ptype, "aliases": aliases, "phone": "", "created_at": created}
        for pid, name, ptype, aliases in SEED_PARTIES
    ])
    names = {p[0]: p[1] for p in SEED_PARTIES}
    types = {p[0]: p[2] for p in SEED_PARTIES}
    today = datetime.now(IST).replace(minute=0, second=0, microsecond=0)
    docs = []
    for pid, typ, amt, mode, note, days, hour in SEED_TXNS:
        ts = (today - timedelta(days=days)).replace(hour=hour)
        if ts > datetime.now(IST):
            ts = datetime.now(IST) - timedelta(minutes=30)
        at = ts.astimezone(timezone.utc).isoformat()
        docs.append({
            "id": str(uuid.uuid4()), "client_id": f"seed-{uuid.uuid4()}", "party_id": pid,
            "party_name": names[pid], "party_type": types[pid], "txn_type": typ,
            "amount_paise": to_paise(amt), "mode": mode, "note": note, "created_at": at,
            "status": "CONFIRMED", "source": "seed", "transcript": "",
            "audit": [{"action": "CREATED", "at": at, "actor": "demo-seed", "detail": "Seeded demo entry"}],
        })
    await db.transactions.insert_many(docs)
