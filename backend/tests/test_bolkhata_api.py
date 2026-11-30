# BolKhata API regression tests: parties, transactions (idempotency, validation, void), dashboard, hisab, settings, voice
import os
import uuid
from datetime import datetime
from zoneinfo import ZoneInfo

import pytest
import requests
from pymongo import MongoClient
from dotenv import dotenv_values

BASE_URL = os.environ.get("REACT_APP_BACKEND_URL") or dotenv_values("/app/frontend/.env")["REACT_APP_BACKEND_URL"]
BASE_URL = BASE_URL.rstrip("/")
API = f"{BASE_URL}/api"
TODAY = datetime.now(ZoneInfo("Asia/Kolkata")).strftime("%Y-%m-%d")

CREATED_TXNS: list = []
CREATED_PARTIES: list = []


@pytest.fixture(scope="module", autouse=True)
def cleanup():
    """Delete only records this module created, by id (no delete API exists)."""
    yield
    env = dotenv_values("/app/backend/.env")
    db = MongoClient(env["MONGO_URL"])[env["DB_NAME"]]
    if CREATED_TXNS:
        db.transactions.delete_many({"id": {"$in": CREATED_TXNS}})
    if CREATED_PARTIES:
        db.parties.delete_many({"id": {"$in": CREATED_PARTIES}})


@pytest.fixture
def s():
    return requests.Session()


def bal(s, pid):
    return s.get(f"{API}/parties/{pid}").json()["party"]["balance"]


def post_txn(s, **kw):
    body = {"client_id": f"TEST_{uuid.uuid4()}", "party_id": "p_ramesh", "txn_type": "CUSTOMER_UDHAAR",
            "amount": 100, "mode": "CREDIT", "note": "TEST_note", **kw}
    r = s.post(f"{API}/transactions", json=body)
    if r.status_code == 200:
        CREATED_TXNS.append(r.json()["transaction"]["id"])
    return r, body


# Health + seed
class TestBasics:
    def test_root(self, s):
        r = s.get(f"{API}/")
        assert r.status_code == 200 and r.json()["status"] == "ok"

    def test_parties_seed(self, s):
        r = s.get(f"{API}/parties")
        assert r.status_code == 200
        names = {p["name"]: p for p in r.json()}
        for n in ["Ramesh Sharma", "Sunita", "Amit Verma", "Priya Gupta", "Mahavir Traders", "Gupta Distributors", "Sharma Wholesale"]:
            assert n in names
        assert all("_id" not in p for p in r.json())

    def test_parties_filter_search(self, s):
        c = s.get(f"{API}/parties", params={"party_type": "supplier"}).json()
        assert {p["party_type"] for p in c} == {"supplier"}
        q = s.get(f"{API}/parties", params={"q": "sharma"}).json()
        assert {p["name"] for p in q} == {"Ramesh Sharma", "Sharma Wholesale"}

    def test_party_404(self, s):
        assert s.get(f"{API}/parties/nope").status_code == 404


# Transactions
class TestTransactions:
    def test_create_and_balance(self, s):
        before = bal(s, "p_ramesh")
        r, _ = post_txn(s, amount=250)
        assert r.status_code == 200
        d = r.json()
        assert d["duplicate"] is False and d["transaction"]["amount"] == 250
        assert d["new_balance"] == before + 250
        assert bal(s, "p_ramesh") == before + 250

    def test_idempotent_client_id(self, s):
        r1, body = post_txn(s, amount=50)
        r2 = s.post(f"{API}/transactions", json=body)
        assert r2.status_code == 200 and r2.json()["duplicate"] is True
        assert r2.json()["transaction"]["id"] == r1.json()["transaction"]["id"]

    def test_preview(self, s):
        before = bal(s, "p_mahavir")
        r = s.post(f"{API}/transactions/preview", json={"party_id": "p_mahavir", "txn_type": "SUPPLIER_PAYMENT", "amount": 5000})
        assert r.status_code == 200
        assert r.json()["previous_balance"] == before and r.json()["new_balance"] == before - 5000

    def test_preview_type_mismatch(self, s):
        r = s.post(f"{API}/transactions/preview", json={"party_id": "p_mahavir", "txn_type": "CUSTOMER_UDHAAR", "amount": 5})
        assert r.status_code == 422

    def test_invalid_mode(self, s):
        r, _ = post_txn(s, mode="CASH")
        assert r.status_code == 422

    def test_high_value_requires_ack(self, s):
        r, _ = post_txn(s, party_id="p_gupta", txn_type="SUPPLIER_PURCHASE", amount=15000)
        assert r.status_code == 422
        r, _ = post_txn(s, party_id="p_gupta", txn_type="SUPPLIER_PURCHASE", amount=15000, high_value_ack=True)
        assert r.status_code == 200

    def test_negative_amount(self, s):
        r, _ = post_txn(s, amount=-5)
        assert r.status_code == 422

    def test_void_and_audit(self, s):
        before = bal(s, "p_sunita")
        r, _ = post_txn(s, party_id="p_sunita", txn_type="CUSTOMER_PAYMENT", amount=200, mode="UPI")
        tid = r.json()["transaction"]["id"]
        assert bal(s, "p_sunita") == before - 200
        last = s.get(f"{API}/transactions/last-eligible").json()["transaction"]
        assert last["id"] == tid
        v = s.post(f"{API}/transactions/{tid}/void", json={"reason": "TEST undo"})
        assert v.status_code == 200 and v.json()["transaction"]["status"] == "VOIDED"
        assert [a["action"] for a in v.json()["transaction"]["audit"]][-1] == "VOIDED"
        assert bal(s, "p_sunita") == before
        v2 = s.post(f"{API}/transactions/{tid}/void", json={})
        assert v2.json()["already_voided"] is True
        led = s.get(f"{API}/parties/p_sunita").json()["transactions"]
        assert any(t["id"] == tid and t["status"] == "VOIDED" for t in led)

    def test_void_404(self, s):
        assert s.post(f"{API}/transactions/nope/void", json={}).status_code == 404


# Dashboard / Hisab / CSV
class TestReports:
    def test_dashboard(self, s):
        d = s.get(f"{API}/dashboard").json()
        parties = s.get(f"{API}/parties").json()
        assert d["receivable"] == sum(p["balance"] for p in parties if p["party_type"] == "customer")
        assert d["payable"] == sum(p["balance"] for p in parties if p["party_type"] == "supplier")
        assert d["date"] == TODAY and "recent" in d

    def test_hisab_day_month(self, s):
        d = s.get(f"{API}/hisab", params={"period": "day", "date": TODAY})
        assert d.status_code == 200 and "summary" in d.json()
        m = s.get(f"{API}/hisab", params={"period": "month", "date": TODAY[:7]})
        assert m.status_code == 200 and len(m.json()["days"]) >= 1

    def test_hisab_bad_date(self, s):
        assert s.get(f"{API}/hisab", params={"period": "day", "date": "xx"}).status_code == 422

    def test_csv(self, s):
        r = s.get(f"{API}/hisab/export.csv", params={"period": "month", "date": TODAY[:7]})
        assert r.status_code == 200 and "text/csv" in r.headers["content-type"]
        assert "attachment" in r.headers["content-disposition"]
        assert r.text.startswith("Date,Time,Party")


# Settings + voice placeholders + party create
class TestSettingsVoice:
    def test_settings_roundtrip(self, s):
        orig = s.get(f"{API}/settings").json()
        assert orig["sarvam_configured"] is False
        body = {k: orig[k] for k in ("shop_name", "owner_name", "upi_id", "stt_provider", "tts_provider", "voice_language")}
        r = s.put(f"{API}/settings", json={**body, "shop_name": "TEST_Shop"})
        assert r.json()["shop_name"] == "TEST_Shop"
        assert s.get(f"{API}/settings").json()["shop_name"] == "TEST_Shop"
        s.put(f"{API}/settings", json=body)
        assert s.get(f"{API}/settings").json()["shop_name"] == orig["shop_name"]

    def test_voice(self, s):
        p = s.get(f"{API}/voice/providers").json()
        assert any(x["id"] == "sarvam" and x["available"] is False for x in p["stt"])
        assert s.post(f"{API}/voice/stt").status_code == 501

    def test_create_party_and_dup(self, s):
        name = f"TEST_Party {uuid.uuid4().hex[:5]}"
        r = s.post(f"{API}/parties", json={"name": name, "party_type": "customer", "phone": "9000000000"})
        assert r.status_code == 200
        CREATED_PARTIES.append(r.json()["id"])
        assert r.json()["balance"] == 0
        assert s.get(f"{API}/parties/{r.json()['id']}").json()["party"]["name"] == name
        assert s.post(f"{API}/parties", json={"name": name.upper(), "party_type": "customer"}).status_code == 409

    def test_party_name_regex_chars(self, s):
        # names with regex meta characters should not crash duplicate check
        r = s.post(f"{API}/parties", json={"name": "TEST_(A+", "party_type": "supplier"})
        if r.status_code == 200:
            CREATED_PARTIES.append(r.json()["id"])
        assert r.status_code in (200, 409)
