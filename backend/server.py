import asyncio
import csv
import io
import logging
import os
import re
import uuid
from contextlib import suppress
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import List, Literal, Optional

from dotenv import load_dotenv
from fastapi import APIRouter, FastAPI, HTTPException, Query
from fastapi.responses import StreamingResponse
from motor.motor_asyncio import AsyncIOMotorClient
from pydantic import BaseModel, Field, field_validator
from pymongo import ASCENDING, DESCENDING, IndexModel
from pymongo.errors import DuplicateKeyError
from starlette.middleware.cors import CORSMiddleware

import ledger
from ledger import IST, TXN_TYPES, now_iso, public_txn, to_paise

ROOT_DIR = Path(__file__).parent
load_dotenv(ROOT_DIR / '.env')

client = AsyncIOMotorClient(os.environ['MONGO_URL'])
db = client[os.environ['DB_NAME']]

INDEXES: dict[str, list[IndexModel]] = {
    "parties": [
        IndexModel([("id", ASCENDING)], name="id", unique=True),
        IndexModel([("party_type", ASCENDING)], name="party_type"),
    ],
    "transactions": [
        IndexModel([("id", ASCENDING)], name="id", unique=True),
        IndexModel([("client_id", ASCENDING)], name="client_id", unique=True),
        IndexModel([("party_id", ASCENDING), ("created_at", DESCENDING)], name="party_created"),
        IndexModel([("created_at", DESCENDING)], name="created_desc"),
        IndexModel([("status", ASCENDING)], name="status"),
    ],
}


async def ensure_indexes() -> None:
    for collection, models in INDEXES.items():
        for model in models:
            try:
                await db[collection].create_indexes([model])
            except Exception as exc:
                logging.getLogger(__name__).error("ensure_indexes(%s.%s): %s", collection, model.document["name"], exc)


app = FastAPI(title="BolKhata API")
api = APIRouter(prefix="/api")

TxnType = Literal["CUSTOMER_UDHAAR", "CUSTOMER_PAYMENT", "SUPPLIER_PURCHASE", "SUPPLIER_PAYMENT"]
Mode = Literal["CASH", "UPI", "CREDIT"]


class TxnCreate(BaseModel):
    client_id: str = Field(min_length=8, max_length=80)
    party_id: str
    txn_type: TxnType
    amount: float = Field(gt=0, le=10_000_000)
    mode: Mode
    note: str = Field(default="", max_length=300)
    source: Literal["voice", "manual"] = "manual"
    transcript: str = Field(default="", max_length=500)
    created_at: Optional[str] = None
    high_value_ack: bool = False

    @field_validator("note", "transcript")
    @classmethod
    def strip(cls, v: str) -> str:
        return v.strip()


class TxnPreview(BaseModel):
    party_id: str
    txn_type: TxnType
    amount: float = Field(gt=0, le=10_000_000)


class VoidBody(BaseModel):
    reason: str = Field(default="Undo by shopkeeper", max_length=200)


class PartyCreate(BaseModel):
    name: str = Field(min_length=2, max_length=60)
    party_type: Literal["customer", "supplier"]
    phone: str = Field(default="", max_length=20)


class SettingsBody(BaseModel):
    shop_name: str = Field(min_length=1, max_length=60)
    owner_name: str = Field(default="", max_length=60)
    upi_id: str = Field(default="", max_length=60)
    stt_provider: Literal["browser", "sarvam"] = "browser"
    tts_provider: Literal["browser", "sarvam", "off"] = "browser"
    voice_language: Literal["en-IN", "hi-IN"] = "en-IN"


DEFAULT_SETTINGS = {"shop_name": "BolKhata", "owner_name": "", "upi_id": "", "stt_provider": "browser",
                    "tts_provider": "browser", "voice_language": "en-IN"}


async def get_party_or_404(party_id: str) -> dict:
    p = await db.parties.find_one({"id": party_id}, {"_id": 0})
    if not p:
        raise HTTPException(404, "Party not found")
    return p


async def party_with_balance(p: dict, balances: Optional[dict] = None) -> dict:
    if balances is None:
        bal = await ledger.party_balance_paise(db, p["id"])
        last = await db.transactions.find_one({"party_id": p["id"]}, {"_id": 0, "created_at": 1}, sort=[("created_at", -1)])
        last_at = last["created_at"] if last else None
    else:
        b = balances.get(p["id"], {"balance_paise": 0, "last": None})
        bal, last_at = b["balance_paise"], b["last"]
    return {**p, "balance": bal / 100, "last_txn_at": last_at}


@api.get("/")
async def root():
    return {"app": "BolKhata", "status": "ok"}


@api.get("/parties")
async def list_parties(party_type: Optional[Literal["customer", "supplier"]] = None, q: str = ""):
    filt = {"party_type": party_type} if party_type else {}
    parties = await db.parties.find(filt, {"_id": 0}).sort("name", 1).to_list(500)
    balances = await ledger.all_balances(db)
    out = [await party_with_balance(p, balances) for p in parties]
    if q:
        ql = q.lower().strip()
        out = [p for p in out if ql in p["name"].lower() or ql in (p.get("phone") or "")]
    return out


@api.post("/parties")
async def create_party(body: PartyCreate):
    name = " ".join(body.name.split())
    if await db.parties.find_one({"name": {"$regex": f"^{re.escape(name)}$", "$options": "i"}, "party_type": body.party_type}):
        raise HTTPException(409, "Is naam ki party pehle se hai")
    doc = {"id": f"p_{uuid.uuid4().hex[:10]}", "name": name, "party_type": body.party_type, "aliases": [],
           "phone": body.phone.strip(), "created_at": now_iso()}
    await db.parties.insert_one(doc)
    doc.pop("_id", None)
    return await party_with_balance(doc)


@api.get("/parties/{party_id}")
async def get_party(party_id: str):
    p = await party_with_balance(await get_party_or_404(party_id))
    txns = await db.transactions.find({"party_id": party_id}, {"_id": 0}).sort("created_at", -1).to_list(1000)
    running = p["balance"] * 100
    rows = []
    for t in txns:
        rows.append({**public_txn(t), "balance_after": running / 100})
        running -= ledger.signed_paise(t)
    return {"party": p, "transactions": rows}


@api.post("/transactions/preview")
async def preview(body: TxnPreview):
    p = await get_party_or_404(body.party_id)
    if TXN_TYPES[body.txn_type]["party_type"] != p["party_type"]:
        raise HTTPException(422, "Transaction type party type se match nahi karta")
    prev = await ledger.party_balance_paise(db, p["id"])
    new = prev + TXN_TYPES[body.txn_type]["sign"] * to_paise(body.amount)
    return {"party_id": p["id"], "previous_balance": prev / 100, "new_balance": new / 100}


@api.post("/transactions")
async def create_txn(body: TxnCreate):
    existing = await db.transactions.find_one({"client_id": body.client_id}, {"_id": 0})
    if existing:
        return {"transaction": public_txn(existing), "duplicate": True,
                "new_balance": await ledger.party_balance_paise(db, existing["party_id"]) / 100}
    p = await get_party_or_404(body.party_id)
    rule = TXN_TYPES[body.txn_type]
    if rule["party_type"] != p["party_type"]:
        raise HTTPException(422, "Transaction type party type se match nahi karta")
    if body.mode not in rule["modes"]:
        raise HTTPException(422, f"Mode {body.mode} is not valid for {body.txn_type}")
    if body.amount > 10000 and not body.high_value_ack:
        raise HTTPException(422, "₹10,000 se upar ki entry ke liye explicit confirmation chahiye")
    created = now_iso()
    if body.created_at:
        try:
            dt = datetime.fromisoformat(body.created_at.replace("Z", "+00:00"))
        except ValueError:
            raise HTTPException(422, "Invalid created_at")
        if dt.tzinfo is None:
            raise HTTPException(422, "created_at must include timezone")
        created = dt.astimezone(timezone.utc).isoformat()
    synced = now_iso()
    doc = {
        "id": str(uuid.uuid4()), "client_id": body.client_id, "party_id": p["id"], "party_name": p["name"],
        "party_type": p["party_type"], "txn_type": body.txn_type, "amount_paise": to_paise(body.amount),
        "mode": body.mode, "note": body.note, "created_at": created, "status": "CONFIRMED",
        "source": body.source, "transcript": body.transcript, "synced_at": synced,
        "audit": [{"action": "CREATED", "at": created, "actor": "shopkeeper",
                   "detail": f"Confirmed via {body.source}" + (" (high value acknowledged)" if body.high_value_ack else "")},
                  {"action": "SYNCED", "at": synced, "actor": "system", "detail": "Received by server"}],
    }
    try:
        await db.transactions.insert_one(doc)
    except DuplicateKeyError:
        existing = await db.transactions.find_one({"client_id": body.client_id}, {"_id": 0})
        return {"transaction": public_txn(existing), "duplicate": True,
                "new_balance": await ledger.party_balance_paise(db, existing["party_id"]) / 100}
    return {"transaction": public_txn(doc), "duplicate": False,
            "new_balance": await ledger.party_balance_paise(db, p["id"]) / 100}


@api.get("/transactions")
async def list_txns(limit: int = Query(20, ge=1, le=200), include_voided: bool = True):
    filt = {} if include_voided else {"status": "CONFIRMED"}
    txns = await db.transactions.find(filt, {"_id": 0}).sort("created_at", -1).limit(limit).to_list(limit)
    return [public_txn(t) for t in txns]


@api.get("/transactions/last-eligible")
async def last_eligible():
    since = (datetime.now(timezone.utc) - timedelta(hours=24)).isoformat()
    t = await db.transactions.find_one({"status": "CONFIRMED", "source": {"$ne": "seed"}, "created_at": {"$gte": since}},
                                       {"_id": 0}, sort=[("created_at", -1)])
    return {"transaction": public_txn(t) if t else None}


@api.post("/transactions/{txn_id}/void")
async def void_txn(txn_id: str, body: VoidBody):
    t = await db.transactions.find_one({"id": txn_id}, {"_id": 0})
    if not t:
        raise HTTPException(404, "Transaction not found")
    if t["status"] == "VOIDED":
        return {"transaction": public_txn(t), "already_voided": True,
                "new_balance": await ledger.party_balance_paise(db, t["party_id"]) / 100}
    entry = {"action": "VOIDED", "at": now_iso(), "actor": "shopkeeper", "detail": body.reason}
    await db.transactions.update_one({"id": txn_id, "status": "CONFIRMED"},
                                     {"$set": {"status": "VOIDED", "voided_at": entry["at"]}, "$push": {"audit": entry}})
    t = await db.transactions.find_one({"id": txn_id}, {"_id": 0})
    return {"transaction": public_txn(t), "already_voided": False,
            "new_balance": await ledger.party_balance_paise(db, t["party_id"]) / 100}


@api.get("/dashboard")
async def dashboard():
    balances = await ledger.all_balances(db)
    parties = await db.parties.find({}, {"_id": 0, "id": 1, "party_type": 1}).to_list(1000)
    rec = sum(balances.get(p["id"], {}).get("balance_paise", 0) for p in parties if p["party_type"] == "customer")
    pay = sum(balances.get(p["id"], {}).get("balance_paise", 0) for p in parties if p["party_type"] == "supplier")
    today = datetime.now(IST).strftime("%Y-%m-%d")
    start, end = ledger.ist_range("day", today)
    todays = await db.transactions.find({"created_at": {"$gte": start, "$lt": end}}, {"_id": 0}).to_list(2000)
    recent = await db.transactions.find({}, {"_id": 0}).sort("created_at", -1).limit(15).to_list(15)
    return {"receivable": rec / 100, "payable": pay / 100, "today": ledger.summarize(todays), "date": today,
            "customers_due": sum(1 for p in parties if p["party_type"] == "customer" and balances.get(p["id"], {}).get("balance_paise", 0) > 0),
            "suppliers_due": sum(1 for p in parties if p["party_type"] == "supplier" and balances.get(p["id"], {}).get("balance_paise", 0) > 0),
            "recent": [public_txn(t) for t in recent]}


def validate_date(period: str, date: str) -> None:
    try:
        datetime.strptime(date, "%Y-%m" if period == "month" else "%Y-%m-%d")
    except ValueError:
        raise HTTPException(422, "Invalid date")


async def hisab_txns(period: str, date: str) -> list:
    validate_date(period, date)
    start, end = ledger.ist_range(period, date)
    return await db.transactions.find({"created_at": {"$gte": start, "$lt": end}}, {"_id": 0}).sort("created_at", 1).to_list(5000)


@api.get("/hisab")
async def hisab(period: Literal["day", "month"] = "day", date: str = Query(...)):
    txns = await hisab_txns(period, date)
    days = {}
    if period == "month":
        for t in txns:
            d = datetime.fromisoformat(t["created_at"]).astimezone(IST).strftime("%Y-%m-%d")
            days.setdefault(d, []).append(t)
    return {"period": period, "date": date, "summary": ledger.summarize(txns),
            "days": [{"date": d, **ledger.summarize(v)} for d, v in sorted(days.items())],
            "entries": [public_txn(t) for t in txns]}


TYPE_LABEL = {"CUSTOMER_UDHAAR": "Udhaar diya", "CUSTOMER_PAYMENT": "Payment mila",
              "SUPPLIER_PURCHASE": "Maal kharida", "SUPPLIER_PAYMENT": "Supplier ko payment"}


@api.get("/hisab/export.csv")
async def export_csv(period: Literal["day", "month"] = "day", date: str = Query(...)):
    txns = await hisab_txns(period, date)
    buf = io.StringIO()
    w = csv.writer(buf)
    w.writerow(["Date", "Time", "Party", "Party Type", "Transaction", "Mode", "Amount (INR)", "Note", "Status", "Transaction ID"])
    for t in txns:
        dt = datetime.fromisoformat(t["created_at"]).astimezone(IST)
        w.writerow([dt.strftime("%Y-%m-%d"), dt.strftime("%H:%M"), t["party_name"], t["party_type"],
                    TYPE_LABEL[t["txn_type"]], t["mode"], f"{t['amount_paise'] / 100:.2f}", t.get("note", ""),
                    t["status"], t["id"]])
    s = ledger.summarize(txns)
    w.writerow([])
    for k in ("credit_given", "payments_received", "received_cash", "received_upi", "supplier_purchases",
              "supplier_payouts", "paid_cash", "paid_upi", "net_cash", "net_upi"):
        w.writerow([k.replace("_", " ").title(), "", "", "", "", "", f"{s[k]:.2f}"])
    buf.seek(0)
    fname = f"bolkhata-hisab-{date}.csv"
    return StreamingResponse(iter([buf.getvalue()]), media_type="text/csv",
                             headers={"Content-Disposition": f'attachment; filename="{fname}"'})


@api.get("/settings")
async def get_settings():
    s = await db.settings.find_one({"id": "shop"}, {"_id": 0}) or {}
    return {**DEFAULT_SETTINGS, **{k: v for k, v in s.items() if k != "id"},
            "sarvam_configured": bool(os.environ.get("SARVAM_API_KEY"))}


@api.put("/settings")
async def put_settings(body: SettingsBody):
    await db.settings.update_one({"id": "shop"}, {"$set": body.model_dump()}, upsert=True)
    return await get_settings()


@api.get("/voice/providers")
async def voice_providers():
    configured = bool(os.environ.get("SARVAM_API_KEY"))
    return {"stt": [{"id": "browser", "available": True}, {"id": "sarvam", "model": "saaras", "available": configured}],
            "tts": [{"id": "browser", "available": True}, {"id": "sarvam", "model": "bulbul", "available": configured}],
            "parser": [{"id": "rules", "available": True}, {"id": "llm", "available": False}]}


@api.post("/voice/stt")
async def sarvam_stt():
    if not os.environ.get("SARVAM_API_KEY"):
        raise HTTPException(501, "Sarvam Saaras STT is not configured. Add SARVAM_API_KEY to enable.")
    raise HTTPException(501, "Sarvam adapter placeholder — implementation pending")


@api.post("/demo/reset")
async def reset_demo():
    await ledger.seed(db, force=True)
    return {"ok": True}


app.include_router(api)
app.add_middleware(CORSMiddleware, allow_credentials=True,
                   allow_origins=os.environ.get('CORS_ORIGINS', '*').split(','),
                   allow_methods=["*"], allow_headers=["*"])

logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(name)s - %(levelname)s - %(message)s')


@app.on_event("startup")
async def startup():
    app.state.index_task = asyncio.create_task(ensure_indexes())
    await ledger.seed(db)


@app.on_event("shutdown")
async def shutdown_db_client():
    app.state.index_task.cancel()
    with suppress(asyncio.CancelledError):
        await app.state.index_task
    client.close()
