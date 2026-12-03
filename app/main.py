"""BizAPI: FastAPI app with CRUD, filtering, stats, outreach queue, and weekly refresh scheduler."""

import logging
import os
from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone

from apscheduler.schedulers.asyncio import AsyncIOScheduler
from apscheduler.triggers.cron import CronTrigger
from fastapi import Depends, FastAPI, HTTPException, Query, Request, Response
from fastapi.responses import JSONResponse
from pydantic import BaseModel, Field
from pymongo import ASCENDING, MongoClient

from app.refresh import DB_NAME, MONGO_URI, COLLECTION, run_refresh

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(levelname)s %(message)s")
log = logging.getLogger("bizapi")

API_KEY = os.environ.get("API_KEY", "")  # if empty, auth is disabled (local/on-prem only)
REFRESH_CRON = os.environ.get("REFRESH_CRON", "0 4 * * 0")  # Sunday 04:00 by default


def get_db():
    client = MongoClient(MONGO_URI, serverSelectionTimeoutMS=5000)
    try:
        return client[DB_NAME]
    finally:
        pass


col_holder = {}


def col():
    if col_holder.get("col") is None:
        col_holder["col"] = get_db()[COLLECTION]
    return col_holder["col"]


def state_col():
    if col_holder.get("state") is None:
        col_holder["state"] = get_db()["refresh_state"]
    return col_holder["state"]


async def require_key(request: Request):
    if not API_KEY:
        return
    key = request.headers.get("X-API-Key") or request.query_params.get("api_key")
    if key != API_KEY:
        raise HTTPException(status_code=401, detail="invalid or missing X-API-Key")


scheduler = AsyncIOScheduler()


def parse_cron(expr: str):
    parts = expr.split()
    if len(parts) != 5:
        raise ValueError("REFRESH_CRON must have 5 fields (minute hour day month weekday)")
    return CronTrigger(minute=parts[0], hour=parts[1], day=parts[2], month=parts[3],
                       day_of_week=parts[4])


@asynccontextmanager
async def lifespan(app: FastAPI):
    scheduler.add_job(run_refresh_job, parse_cron(REFRESH_CRON), id="weekly_refresh")
    scheduler.start()
    log.info("scheduler started with cron %r", REFRESH_CRON)
    yield
    scheduler.shutdown()


async def run_refresh_job():
    log.info("weekly refresh starting")
    results = await asyncio.to_thread(run_refresh, None, "cron")
    log.info("weekly refresh done: %s", results.get("totals") if isinstance(results, dict) else results)
    return results


app = FastAPI(title="Metro Vancouver Business Database API", version="1.0.0",
              description="Unified business-licence database for Metro Vancouver. "
                          "Weekly auto-refresh from municipal sources, dedup by construction.",
              lifespan=lifespan)


# ------------------------------------------------------------------ schemas
class BusinessCreate(BaseModel):
    municipality: str = Field(..., description="e.g. 'Vancouver' or 'My List'")
    business_name: str
    dba_name: str | None = None
    address: str | None = None
    postal_code: str | None = None
    phones: list[str] = []
    emails: list[str] = []
    website: str | None = None
    business_type: str | None = None
    note: str | None = None
    is_active: bool = True


class BusinessPatch(BaseModel):
    business_name: str | None = None
    dba_name: str | None = None
    address: str | None = None
    postal_code: str | None = None
    phones: list[str] | None = None
    emails: list[str] | None = None
    website: str | None = None
    business_type: str | None = None
    note: str | None = None
    is_active: bool | None = None
    pitch_type: str | None = Field(None, description="no_site | migrate_static | redesign | skip")
    site_score: float | None = None
    contact_status: str | None = Field(None, description="e.g. new | contacted | replied | won | lost")


# ------------------------------------------------------------------- helpers
PROJECTION = {"_id": 0}


def build_filter(
    municipality: str | None,
    active: bool | None,
    has_phone: bool | None,
    has_email: bool | None,
    has_website: bool | None,
    q: str | None,
    licence_number: str | None,
    pitch_type: str | None,
    year_opened: int | None,
):
    f: dict = {}
    if municipality:
        f["municipality"] = {"$in": [s.strip() for s in municipality.split(",")]}
    if active is not None:
        f["is_active"] = active
    if has_phone is not None:
        f["phones"] = {"$ne": []} if has_phone else {"$in": [[], None]}
    if has_email is not None:
        f["emails"] = {"$ne": []} if has_email else {"$in": [[], None]}
    if has_website is not None:
        f["website"] = {"$nin": [None, ""]} if has_website else {"$in": [None, ""]}
    if q:
        f["$text"] = {"$search": q}
    if licence_number:
        f["licence_number"] = {"$regex": licence_number, "$options": "i"}
    if pitch_type:
        f["pitch_type"] = pitch_type
    if year_opened is not None:
        f["year_opened"] = year_opened
    return f


# --------------------------------------------------------------------- routes
@app.get("/health")
def health():
    ok = True
    try:
        col().find_one({}, {"_id": 1})
    except Exception:  # noqa: BLE001
        ok = False
    return {"ok": ok, "db": DB_NAME, "collection": COLLECTION,
            "documents": col().count_documents({}) if ok else None}


@app.get("/businesses", dependencies=[Depends(require_key)])
def list_businesses(
    municipality: str | None = Query(None, description="comma-separated, e.g. 'Burnaby,Surrey'"),
    active: bool | None = None,
    has_phone: bool | None = None,
    has_email: bool | None = None,
    has_website: bool | None = None,
    q: str | None = Query(None, description="text search over names"),
    licence_number: str | None = None,
    pitch_type: str | None = None,
    year_opened: int | None = Query(None, description="New Westminster year_opened filter"),
    limit: int = Query(50, ge=1, le=1000),
    offset: int = Query(0, ge=0),
    sort: str = Query("business_name", description="field to sort by"),
    direction: int = Query(1, ge=-1, le=1),
):
    flt = build_filter(municipality, active, has_phone, has_email, has_website,
                       q, licence_number, pitch_type, year_opened)
    cursor = (col().find(flt)
              .sort(sort, direction).skip(offset).limit(limit))
    total = col().count_documents(flt)
    docs = []
    for d in cursor:
        d["_id"] = str(d["_id"])
        docs.append(d)
    return {"total": total, "limit": limit, "offset": offset, "items": docs}


@app.get("/businesses/{doc_id}", dependencies=[Depends(require_key)])
def get_business(doc_id: str):
    from bson import ObjectId
    try:
        d = col().find_one({"_id": ObjectId(doc_id)}, {"_id": 0})
    except Exception:  # noqa: BLE001
        raise HTTPException(400, "invalid id")
    if not d:
        raise HTTPException(404, "not found")
    return d


@app.post("/businesses", status_code=201, dependencies=[Depends(require_key)])
def create_business(b: BusinessCreate, request: Request):
    import hashlib
    k = hashlib.md5(("manual|" + b.municipality + "|" + b.business_name + "|"
                     + (b.address or "")).encode()).hexdigest()
    doc = {"_key": k, "municipality": b.municipality,
           "business_name": b.business_name, "dba_name": b.dba_name,
           "address": b.address, "postal_code": b.postal_code,
           "phones": b.phones, "emails": b.emails, "website": b.website,
           "business_type": b.business_type, "note": b.note,
           "is_active": b.is_active, "status": "Manual entry",
           "province": "BC", "country": "CA", "city": b.municipality,
           "source_file": "manual", "source_url": None,
           "ingested_at": datetime.now(timezone.utc)}
    res = col().update_one({"_key": k}, {"$set": doc}, upsert=True)
    d = col().find_one({"_key": k}, {"_id": 1})
    return {"id": str(d["_id"]), "created": res.upserted_id is not None}


@app.patch("/businesses/{doc_id}", dependencies=[Depends(require_key)])
def patch_business(doc_id: str, p: BusinessPatch):
    from bson import ObjectId
    upd = {k: v for k, v in p.model_dump().items() if v is not None}
    if not upd:
        raise HTTPException(400, "empty patch")
    upd["updated_at"] = datetime.now(timezone.utc)
    res = col().update_one({"_id": ObjectId(doc_id)}, {"$set": upd})
    if res.matched_count == 0:
        raise HTTPException(404, "not found")
    return {"patched": list(upd)}


@app.delete("/businesses/{doc_id}", dependencies=[Depends(require_key)])
def delete_business(doc_id: str):
    from bson import ObjectId
    res = col().delete_one({"_id": ObjectId(doc_id)})
    if res.deleted_count == 0:
        raise HTTPException(404, "not found")
    return {"deleted": doc_id}


@app.get("/stats", dependencies=[Depends(require_key)])
def stats():
    c = col()
    total = c.count_documents({})
    by_mun = list(c.aggregate([
        {"$group": {"_id": "$municipality", "total": {"$sum": 1},
                    "active": {"$sum": {"$cond": ["$is_active", 1, 0]}},
                    "phones": {"$sum": {"$cond": [{"$gt": [{"$size": {"$ifNull": ["$phones", []]}}, 0]}, 1, 0]}},
                    "emails": {"$sum": {"$cond": [{"$gt": [{"$size": {"$ifNull": ["$emails", []]}}, 0]}, 1, 0]}},
                    "websites": {"$sum": {"$cond": [{"$and": [{"$ifNull": ["$website", False]}, {"$ne": ["$website", ""]}]}, 1, 0]}}}},
        {"$sort": {"total": -1}}]))
    return {"total": total, "by_municipality": by_mun}


@app.get("/stats/group/{field}", dependencies=[Depends(require_key)])
def group_stats(field: str, active: bool | None = None, limit: int = 30):
    """Answer business questions like: licences by type, by city, by status."""
    allowed = {"business_type", "business_subtype", "status", "municipality", "residency",
               "local_area", "postal_code", "licence_year", "pitch_type", "city", "year_opened"}
    if field not in allowed:
        raise HTTPException(400, f"field must be one of {sorted(allowed)}")
    match = {"is_active": True} if active else {}
    out = list(col().aggregate([
        {"$match": match},
        {"$group": {"_id": f"${field}", "count": {"$sum": 1},
                    "phones": {"$sum": {"$cond": [{"$gt": [{"$size": {"$ifNull": ["$phones", []]}}, 0]}, 1, 0]}}}},
        {"$sort": {"count": -1}},
        {"$limit": limit}]))
    return {"field": field, "items": [x for x in out if x["_id"] is not None]}


@app.get("/outreach", dependencies=[Depends(require_key)])
def outreach_queue(
    municipality: str | None = None,
    limit: int = Query(100, ge=1, le=1000),
    offset: int = 0,
):
    """Prioritised contact queue: active businesses with phones/emails/websites,
    new registrations boosted."""
    flt = build_filter(municipality, True, None, None, None, None, None, None, None)
    flt["$or"] = [{"phones": {"$ne": []}}, {"emails": {"$ne": []}}, {"website": {"$nin": [None, ""]}}]
    recent = (datetime.now(timezone.utc) - timedelta(days=90)).date().isoformat()
    pipeline = [
        {"$match": flt},
        {"$addFields": {"recent": {"$cond": [
            {"$or": [{"$gte": ["$issued_date", recent]},
                     {"$eq": ["$year_opened", datetime.now(timezone.utc).year]}]}, 1, 0]}}},
        {"$sort": {"recent": -1, "business_name": 1}},
        {"$skip": offset}, {"$limit": limit},
        {"$project": {"recent": 1}},
    ]
    items = list(col().aggregate(pipeline))
    for d in items:
        d["_id"] = str(d["_id"])
    return {"total": col().count_documents(flt), "items": items}


@app.post("/refresh", dependencies=[Depends(require_key)])
async def trigger_refresh(source: str | None = Query(None)):
    import asyncio
    run = await asyncio.to_thread(run_refresh, source, "manual")
    return {"triggered_by": "manual", "totals": run["totals"], "sources": run["sources"]}


@app.get("/analytics/runs", dependencies=[Depends(require_key)])
def analytics_runs(limit: int = Query(10, ge=1, le=100)):
    """One record per refresh run, newest first, with harvest totals."""
    runs = list(get_db()["refresh_runs"].find({}, {"sources": 0}, limit=limit)
                .sort("started_at", -1))
    for r in runs:
        r["_id"] = str(r["_id"])
    return {"runs": runs}


@app.get("/analytics/runs/{run_id}", dependencies=[Depends(require_key)])
def analytics_run(run_id: str):
    from bson import ObjectId
    r = get_db()["refresh_runs"].find_one({"_id": ObjectId(run_id)})
    if not r:
        raise HTTPException(404, "run not found")
    r["_id"] = str(r["_id"])
    return r


@app.get("/analytics/weekly", dependencies=[Depends(require_key)])
def analytics_weekly(weeks: int = Query(12, ge=1, le=52)):
    """Harvest aggregated per ISO week: businesses gained, contacts gained."""
    pipeline = [
        {"$group": {
            "_id": {"year": {"$isoWeekYear": "$started_at"}, "week": {"$isoWeek": "$started_at"}},
            "runs": {"$sum": 1},
            "first_run": {"$min": "$started_at"}, "last_run": {"$max": "$started_at"},
            "crawled_minutes": {"$sum": "$duration_s"},
            "pulled": {"$sum": "$totals.pulled"},
            "new_businesses": {"$sum": "$totals.new_docs"},
            "new_active": {"$sum": "$totals.new_active"},
            "new_phones": {"$sum": "$totals.new_phones"},
            "new_emails": {"$sum": "$totals.new_emails"},
            "new_websites": {"$sum": "$totals.new_websites"},
        }},
        {"$sort": {"_id.year": -1, "_id.week": -1}},
        {"$limit": weeks},
    ]
    out = list(get_db()["refresh_runs"].aggregate(pipeline))
    for w in out:
        w["crawled_minutes"] = round(w.get("crawled_minutes", 0) / 60, 1)
    return {"weeks": out}


@app.get("/refresh/status", dependencies=[Depends(require_key)])
def refresh_status():
    return list(state_col().find({}, {"_id": 0}))
