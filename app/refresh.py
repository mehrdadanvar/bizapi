"""BizAPI - Metro Vancouver business licence database API + weekly refresh scheduler."""

import hashlib
import json
import logging
import os
import re
import threading
import time
from datetime import datetime, timezone
from pathlib import Path
from urllib import parse as urlparse
from urllib import request as urlreq

import pandas as pd
import requests
from pymongo import MongoClient, UpdateOne

log = logging.getLogger("bizapi.refresh")

# ---------------------------------------------------------------- config
MONGO_URI = os.environ.get("MONGO_URI", "mongodb://cmkb-admin:cmkb-dev-password@127.0.0.1:27017/?authSource=admin")
DB_NAME = "metro_van_businesses"
COLLECTION = "businesses"
UA = {"User-Agent": "Mozilla/5.0 (X11; Linux x86_64) bizapi-refresh/1.0 (polite; 1 req/s)"}
# politeness: seconds between consecutive hits on the same source
SOURCE_DELAY = float(os.environ.get("SOURCE_DELAY", "0.4"))
STATE_COL = "refresh_state"  # per-source bookkeeping

TODAY = datetime.now(timezone.utc)


def key(*parts) -> str:
    return hashlib.md5("|".join(p or "" for p in parts).encode("utf-8")).hexdigest()


def parse_dt(value, fmts=("%Y/%m/%d %H:%M:%S%z", "%Y-%m-%dT%H:%M:%S%z", "%Y/%m/%d %H:%M:%S", "%Y-%m-%d")):
    if not value:
        return None
    v = value.strip()
    if v.endswith("+00"):
        v = v + "00"
    for f in fmts:
        try:
            return datetime.strptime(v, f).date().isoformat()
        except ValueError:
            continue
    return None


def epoch_ms(v):
    if v in (None, "", "None"):
        return None
    s = str(v).strip()
    # date strings: YYYYMMDD or YYYYMMDDHHMMSS (Coquitlam/NewWest style)
    if s.isdigit() and len(s) in (8, 14):
        try:
            return datetime.strptime(s[:8], "%Y%m%d").date().isoformat()
        except ValueError:
            return None
    try:
        ms = int(s)
        if ms <= 0:
            return None
        if ms > 10_000_000_000:  # epoch milliseconds
            return datetime.fromtimestamp(ms / 1000, tz=timezone.utc).date().isoformat()
        return datetime.fromtimestamp(ms, tz=timezone.utc).date().isoformat()  # epoch seconds
    except (ValueError, TypeError, OSError):
        return None


def base_doc(municipality, source_file, source_url, k):
    return {
        "_key": k,
        "municipality": municipality,
        "licence_number": None, "licence_year": None,
        "business_name": None, "dba_name": None,
        "status": None, "is_active": None,
        "business_type": None, "business_subtype": None, "residency": None, "note": None,
        "unit": None, "unit_type": None, "house": None, "street": None,
        "city": municipality, "province": "BC", "country": "CA",
        "postal_code": None, "local_area": None, "address": None,
        "lat": None, "lon": None, "employees": None,
        "issued_date": None, "expired_date": None, "covers_from": None, "covers_to": None,
        "phones": [], "emails": [], "faxes": [], "website": None,
        "source_file": source_file, "source_url": source_url,
        "ingested_at": datetime.now(timezone.utc),
    }


def make_address(parts):
    return ", ".join(dict.fromkeys(p for p in parts if p)) or None


def polite_sleep():
    time.sleep(SOURCE_DELAY)


def get_json(url, timeout=120, retries=3):
    for i in range(retries):
        try:
            req = urlreq.Request(url, headers=UA)
            with urlreq.urlopen(req, timeout=timeout) as r:
                return json.loads(r.read().decode("utf-8", "replace"))
        except Exception as e:  # noqa: BLE001
            if i == retries - 1:
                raise
            log.warning("get_json retry %s: %s", url[:120], e)
            time.sleep(2 * (i + 1))


def get_text(url, timeout=120, retries=3):
    for i in range(retries):
        try:
            req = urlreq.Request(url, headers=UA)
            with urlreq.urlopen(req, timeout=timeout) as r:
                return r.read().decode("utf-8", "replace")
        except Exception as e:  # noqa: BLE001
            if i == retries - 1:
                raise
            time.sleep(2 * (i + 1))


def flush(col, ops):
    if ops:
        col.bulk_write(ops, ordered=False)
        ops.clear()


# ------------------------------------------------------- state bookkeeping
def get_state(db, source):
    d = db[STATE_COL].find_one({"_id": source})
    return d or {}


def set_state(db, source, **kv):
    kv["updated_at"] = datetime.now(timezone.utc)
    db[STATE_COL].update_one({"_id": source}, {"$set": kv}, upsert=True)


# ===================================================== generic ArcGIS puller
def arcgis_layer_editdate(service_url):
    """Last edit date of an ArcGIS layer, for change detection. None if unknown."""
    try:
        meta = get_json(service_url + "?f=json", timeout=30)
        info = meta.get("editingInfo") or {}
        return info.get("lastEditDate") or meta.get("editDate")
    except Exception:  # noqa: BLE001
        return None


def arcgis_pull(service_url):
    """Full paginated pull of an ArcGIS layer. Returns list of attribute dicts."""
    meta = get_json(service_url + "?f=json", timeout=60)
    page = min(int(meta.get("maxRecordCount") or 2000), 2000)
    rows, offset = [], 0
    while True:
        data = get_json(
            f"{service_url}/query?where=1%3D1&outFields=*&f=json&resultRecordCount={page}&resultOffset={offset}"
        )
        if "error" in data:
            raise RuntimeError(f"arcgis error: {data['error']}")
        feats = data.get("features", [])
        if not feats:
            break
        rows.extend(f["attributes"] for f in feats)
        offset += len(feats)
        polite_sleep()
        if len(feats) < page:
            break
    return rows


def upsert_many(col, docs):
    ops = [UpdateOne({"_key": d["_key"]}, {"$set": d}, upsert=True) for d in docs]
    flush(col, ops)
    return len(docs)


# ============================================================ source refreshers
# Each refresher returns {"source": name, "pulled": n_rows, "upserted": n, "skipped": bool,
#                          "note": str} and is idempotent (upserts on _key).


def refresh_surrey(col, db):
    src = "surrey"
    url = "https://services5.arcgis.com/YRpe0VKTJytZSSIB/arcgis/rest/services/Business%20Licenses/FeatureServer/0"
    st = get_state(db, src)
    edit = arcgis_layer_editdate(url)
    if st.get("edit_date") and edit and st["edit_date"] == edit:
        return {"source": src, "skipped": True, "note": "unchanged since last pull"}
    rows = arcgis_pull(url)
    docs = []
    for r in rows:
        cat = (r.get("BusinessCategory") or "").strip()
        k = key("Surrey", r.get("BusinessName"), r.get("Address"), r.get("PostalCode"))
        d = base_doc("Surrey", "arcgis:surrey_business_directory", "https://data.surrey.ca/dataset/business-licences", k)
        addr = (r.get("Address") or "").strip() or None
        pc = (r.get("PostalCode") or "").strip() or None
        d.update({
            "business_name": (r.get("BusinessName") or "").strip() or None,
            "status": "Issued", "is_active": True,
            "business_type": r.get("LicenseType"),
            "business_subtype": cat or None,
            "local_area": (r.get("TownCentre") or "").strip() or None,
            "street": addr, "postal_code": pc,
            "address": make_address([addr, "Surrey", "BC", pc]),
            "note": "Inter-Municipal" if "Inter-Municipal" in cat else None,
        })
        ph = (r.get("PhoneNumber") or "").strip()
        if ph:
            d["phones"] = [ph]
        docs.append(d)
    n = upsert_many(col, docs)
    set_state(db, src, edit_date=edit, rows=len(rows), upserted=n)
    return {"source": src, "pulled": len(rows), "upserted": n}


def refresh_coquitlam(col, db):
    src = "coquitlam"
    url = "https://services2.arcgis.com/Q6Lq3evZUGfPrN7o/arcgis/rest/services/Business_Licenses/FeatureServer/0"
    st = get_state(db, src)
    edit = arcgis_layer_editdate(url)
    if st.get("edit_date") and edit and st["edit_date"] == edit:
        return {"source": src, "skipped": True, "note": "unchanged since last pull"}
    rows = arcgis_pull(url)
    latest = {}
    for r in rows:
        f = r.get("COL_FOLDER")
        if f not in latest or r.get("OBJECTID", 0) > latest[f].get("OBJECTID", 0):
            latest[f] = r
    docs = []
    for f, r in latest.items():
        try:
            fy = 2000 + int(f.split()[0]) if f and f.split() else None
        except ValueError:
            fy = None
        status = (r.get("U_STATUSCODEDESC") or "").strip() or None
        k = key("Coquitlam", f)
        d = base_doc("Coquitlam", "arcgis:coquitlam", "https://data.coquitlam.ca/datasets/Coquitlam::coquitlam-business-licences", k)
        lat, lon = r.get("LAT"), r.get("LONG")
        d.update({
            "licence_number": f, "licence_year": fy,
            "business_name": (r.get("COLBUSINESSNAME") or "").strip() or None,
            "status": status,
            "is_active": fy == TODAY.year and status in ("Issued", "Renewal", "Conditional"),
            "business_type": (r.get("U_FOLDERTYPEDESC") or "").strip() or None,
            "business_subtype": (r.get("U_SUBCODEDESC") or "").strip() or None,
            "address": (r.get("COL_BUSINESSADDR") or "").strip() or None,
            "street": (r.get("COL_BUSINESSADDR") or "").strip() or None,
            "issued_date": epoch_ms(r.get("ISSUEDATE")),
            "lat": lat if lat and -70 < lat < 70 else None,
            "lon": lon if lon and -140 < lon < -110 else None,
        })
        ph = (r.get("COL_BUSINESSPHONE") or "").strip()
        em = (r.get("EMAILADDRESS") or "").strip()
        if ph:
            d["phones"] = [ph]
        if em and "@" in em:
            d["emails"] = [em.lower()]
        docs.append(d)
    n = upsert_many(col, docs)
    set_state(db, src, edit_date=edit, rows=len(rows), upserted=n)
    return {"source": src, "pulled": len(rows), "upserted": n}


NW_SERVICES = {
    "New Westminster": "https://services3.arcgis.com/A7O8YnTNtzRPIn7T/arcgis/rest/services/BUSINESS_LICENSES/FeatureServer/0",
    "newwest_new_this_year": "https://services3.arcgis.com/A7O8YnTNtzRPIn7T/arcgis/rest/services/BUSINESS_LICENSES_(CURRENT_YEAR)/FeatureServer/0",
}


def refresh_newwest(col, db):
    src = "newwestminster"
    all_url = NW_SERVICES["New Westminster"]
    st = get_state(db, src)
    edit = arcgis_layer_editdate(all_url)
    if st.get("edit_date") and edit and st["edit_date"] == edit:
        return {"source": src, "skipped": True, "note": "unchanged since last pull"}
    rows = arcgis_pull(all_url)
    new_ids = {str(r.get("LICENCE")) for r in arcgis_pull(NW_SERVICES["newwest_new_this_year"])}
    docs = []
    for r in rows:
        lic = r.get("LICENCE")
        k = key("New Westminster", lic, r.get("NWID"))
        d = base_doc("New Westminster", "arcgis:newwestcity", "https://opendata.newwestcity.ca/", k)
        approved = epoch_ms(r.get("APPROVED_DATE"))
        yo = int(r["YEAR_OPENED"]) if str(r.get("YEAR_OPENED", "")).isdigit() else None
        d.update({
            "licence_number": str(lic) if lic else None,
            "licence_year": int(approved[:4]) if approved else None,
            "business_name": (r.get("BUSINESS_NAME") or "").strip() or None,
            "dba_name": (r.get("LICENCEE_NAME") or "").strip() or None,
            "status": "APPROVED", "is_active": True,
            "business_type": (r.get("NAICS_DESCRIPTION") or "").strip() or None,
            "residency": "resident" if r.get("RESIDENT_STATUS") == "RESIDENT" else "non-resident",
            "note": "Inter-Municipal (Metro West IMBL)" if r.get("IMBL") else None,
            "address": (r.get("CIVIC_ADDRESS") or "").strip() or None,
            "street": (r.get("CIVIC_ADDRESS") or "").strip() or None,
            "issued_date": approved, "year_opened": yo,
            "new_this_year": r.get("LICENCE") in new_ids,
        })
        if d["address"] in ("BUSINESS - OUT OF TOWN",):
            d["address"] = None
        docs.append(d)
    n = upsert_many(col, docs)
    set_state(db, src, edit_date=edit, rows=len(rows), upserted=n)
    return {"source": src, "pulled": len(rows), "upserted": n}


def refresh_portmoody(col, db):
    src = "portmoody"
    url = "https://services9.arcgis.com/XMHGoEc3tdJ8TphG/arcgis/rest/services/Business%20Licences/FeatureServer/0"
    st = get_state(db, src)
    edit = arcgis_layer_editdate(url)
    if st.get("edit_date") and edit and st["edit_date"] == edit:
        return {"source": src, "skipped": True, "note": "unchanged since last pull"}
    rows = arcgis_pull(url)
    docs = []
    for r in rows:
        lic = r.get("Licence_Number")
        status = (r.get("Licence_Status") or "").strip() or None
        covers_to = epoch_ms(r.get("Licence_Covers_To_Date"))
        k = key("Port Moody", str(lic), str(r.get("OBJECTID")))
        d = base_doc("Port Moody", "arcgis:portmoody", "https://data-portmoody.opendata.arcgis.com/", k)
        d.update({
            "licence_number": str(lic) if lic else None,
            "business_name": (r.get("Business_Name") or "").strip() or None,
            "status": status,
            "is_active": status == "APPROVED" and bool(covers_to and covers_to >= TODAY.date().isoformat()),
            "business_type": (r.get("Business_Description") or "").strip() or None,
            "business_subtype": (r.get("Business_Category") or "").strip() or None,
            "issued_date": epoch_ms(r.get("Licence_Issued_Date")),
            "covers_from": epoch_ms(r.get("Licence_Covers_From_Date")),
            "covers_to": covers_to,
            "note": " | ".join(x for x in (
                "Home-Based" if r.get("Trade_Home_Based") else None,
                "Inter-Municipal" if r.get("Trade_Intermunicipal") else None,
                "Non-Resident" if r.get("Trade_Non_Resident") else None,
            ) if x) or None,
        })
        if r.get("Trade_Non_Resident"):
            d["residency"] = "non-resident"
        ph = (r.get("Phone") or "").strip()
        web = (r.get("Website") or "").strip()
        if ph:
            d["phones"] = [ph]
        if web:
            d["website"] = web
        docs.append(d)
    n = upsert_many(col, docs)
    set_state(db, src, edit_date=edit, rows=len(rows), upserted=n)
    return {"source": src, "pulled": len(rows), "upserted": n}


def refresh_langley_township(col, db):
    src = "langley_township"
    url = "https://services5.arcgis.com/frpHL0Fv8koQRVWY/arcgis/rest/services/Business_Licenses/FeatureServer/0"
    st = get_state(db, src)
    edit = arcgis_layer_editdate(url)
    if st.get("edit_date") and edit and st["edit_date"] == edit:
        return {"source": src, "skipped": True, "note": "unchanged since last pull"}
    rows = arcgis_pull(url)
    docs = []
    for r in rows:
        k = key("Langley Township", str(r.get("PropertyNumber")), r.get("Business_Name"))
        d = base_doc("Langley Township", "arcgis:tol", "https://data-tol.opendata.arcgis.com/datasets/TOL::business-licenses", k)
        addr = ", ".join(x for x in ((r.get("Civic_Unit") or "").strip(),
                                     (r.get("Civic_House") or "").strip(),
                                     (r.get("Civic_Street") or "").strip()) if x) or None
        d.update({
            "business_name": (r.get("Business_Name") or "").strip() or None,
            "status": "APPROVED", "is_active": True,
            "business_type": (r.get("Category_Desc") or "").strip() or None,
            "business_subtype": (r.get("Detail_Desc") or "").strip() or None,
            "address": make_address([addr, "Langley Township", "BC"]),
            "street": addr,
            "local_area": (r.get("CommunityName") or "").strip() or None,
            "issued_date": epoch_ms(r.get("Approved_Date")),
            "employees": r.get("FullTime_Employees"),
            "lat": r.get("Latitude"), "lon": r.get("Longitude"),
        })
        ph = (r.get("Phone") or "").strip()
        if ph:
            d["phones"] = [ph]
        docs.append(d)
    n = upsert_many(col, docs)
    set_state(db, src, edit_date=edit, rows=len(rows), upserted=n)
    return {"source": src, "pulled": len(rows), "upserted": n}


def refresh_mapleridge(col, db):
    src = "mapleridge"
    url = "https://geoservices.mapleridge.ca/server/rest/services/DataCatalog/EconomicDevelopment/MapServer/2"
    st = get_state(db, src)
    edit = arcgis_layer_editdate(url)
    if st.get("edit_date") and edit and st["edit_date"] == edit:
        return {"source": src, "skipped": True, "note": "unchanged since last pull"}
    rows = arcgis_pull(url)
    docs = []
    for r in rows:
        issued = epoch_ms(r.get("IssueDate"))
        cat = (r.get("LicenceCategory") or "").strip()
        k = key("Maple Ridge", str(r.get("BusinessID")))
        d = base_doc("Maple Ridge", "arcgis:mapleridge", "https://opengov.mapleridge.ca/datasets/mapleridge::business-licences", k)
        d.update({
            "licence_number": str(r.get("BusinessID")) if r.get("BusinessID") else None,
            "licence_year": int(issued[:4]) if issued else None,
            "business_name": (r.get("BusinessName") or "").strip() or None,
            "status": "Issued", "is_active": True,
            "business_type": (r.get("BusinessType") or "").strip() or None,
            "business_subtype": (r.get("BusinessSubType") or "").strip() or None,
            "residency": "non-resident" if cat == "NON RESIDENT" else "resident",
            "unit": (r.get("Unit") or "").strip() or None,
            "house": (r.get("House") or "").strip() or None,
            "street": (r.get("Street") or "").strip() or None,
            "postal_code": (r.get("PostalCode") or "").strip() or None,
            "issued_date": issued,
        })
        if d["street"]:
            d["address"] = make_address([d["unit"], d["house"], d["street"], "Maple Ridge", "BC", d["postal_code"]])
        ph = (r.get("Phone1") or "").strip()
        web = (r.get("WebsiteAddress") or "").strip()
        if ph:
            d["phones"] = [ph]
        if web and "." in web:
            d["website"] = web if web.startswith("http") else "https://" + web
        docs.append(d)
    n = upsert_many(col, docs)
    set_state(db, src, edit_date=edit, rows=len(rows), upserted=n)
    return {"source": src, "pulled": len(rows), "upserted": n}


def refresh_burnaby(col, db):
    src = "burnaby"
    url = "https://gis.burnaby.ca/arcgis/rest/services/OpenData/OpenData1/MapServer/17"
    st = get_state(db, src)
    edit = arcgis_layer_editdate(url)
    if st.get("edit_date") and edit and st["edit_date"] == edit:
        return {"source": src, "skipped": True, "note": "unchanged since last pull"}
    rows = arcgis_pull(url)
    import pyproj  # local import: only needed here
    tr = pyproj.Transformer.from_crs("EPSG:26910", "EPSG:4326", always_xy=True)
    docs = []
    for r in rows:
        covers_from = parse_dt(str(r.get("COVERS_FROM", "")))
        covers_to = parse_dt(str(r.get("COVERS_TO", "")))
        fy = int(covers_from[:4]) if covers_from else None
        k = key("Burnaby", (r.get("LICENCE_NUMBER") or "").strip(), covers_from or "")
        street_raw = (r.get("STREET") or "").strip()
        non_res = street_raw.upper() == "BUSINESS - NON RESIDENT"
        d = base_doc("Burnaby", "arcgis:burnaby", "https://opendata-burnaby.hub.arcgis.com/datasets/burnaby::business-licences", k)
        d.update({
            "licence_number": (r.get("LICENCE_NUMBER") or "").strip() or None,
            "licence_year": fy,
            "business_name": (r.get("ACCOUNT_NAME") or "").strip() or None,
            "dba_name": (r.get("TRADE_NAME") or "").strip() or None,
            "status": (r.get("LICENCE_STATUS") or "").strip() or None,
            "is_active": bool(covers_to and covers_to >= TODAY.date().isoformat()),
            "business_type": (r.get("LICENCE_TYPE_NAME") or "").strip() or None,
            "residency": "non-resident" if non_res else "resident",
            "unit": (r.get("UNIT") or "").strip() or None,
            "house": (r.get("HOUSE") or "").strip() or None,
            "street": None if non_res else street_raw or None,
            "covers_from": covers_from, "covers_to": covers_to,
        })
        if not non_res:
            d["address"] = make_address([d["unit"], d["house"], d["street"], "Burnaby", "BC"])
        try:
            x, y = float(r.get("X") or 0), float(r.get("Y") or 0)
            if 400000 < x < 600000 and 5300000 < y < 5600000:
                lon, lat = tr.transform(x, y)
                d["lat"], d["lon"] = round(lat, 6), round(lon, 6)
        except (ValueError, TypeError):
            pass
        docs.append(d)
    n = upsert_many(col, docs)
    set_state(db, src, edit_date=edit, rows=len(rows), upserted=n)
    return {"source": src, "pulled": len(rows), "upserted": n}


def refresh_westvancouver(col, db):
    src = "westvancouver"
    url = "https://mapping.westvancouver.ca/server/rest/services/PublishedService_PermitsInternal/MapServer/25"
    st = get_state(db, src)
    edit = arcgis_layer_editdate(url)
    if st.get("edit_date") and edit and st["edit_date"] == edit:
        return {"source": src, "skipped": True, "note": "unchanged since last pull"}
    rows = arcgis_pull(url)
    docs = []
    for r in rows:
        oid = r.get("OBJECTID")
        k = key("West Vancouver", str(r.get("LICENCE_NUMBER")), str(oid))
        mailing = (r.get("BUSINESS_TRADE_MAILING_ADDRESS") or "").replace("\r\n", ", ").strip() or None
        d = base_doc("West Vancouver", "arcgis:westvan", "https://mapping.westvancouver.ca/server/rest/services/PublishedService_PermitsInternal/MapServer/25", k)
        d.update({
            "licence_number": str(r.get("LICENCE_NUMBER")) if r.get("LICENCE_NUMBER") else None,
            "licence_year": r.get("LICENCE_YEAR"),
            "business_name": (r.get("BUSINESS") or "").strip() or None,
            "status": (r.get("LICENCE_STATE") or "").strip() or None,
            "is_active": True,
            "business_type": (r.get("LICENCE_DESCRIPTION") or "").strip() or None,
            "address": mailing,
            "note": " | ".join(x for x in (
                (r.get("INTERMUNICIPAL_STATE") or "").strip().title() if r.get("INTERMUNICIPAL_STATE") else None,
                (r.get("LOCATION_STATE") or "").strip().title() if r.get("LOCATION_STATE") else None,
            ) if x) or None,
        })
        ph = (r.get("BUSINESS_PHONE") or "").strip()
        if ph:
            d["phones"] = [ph]
        docs.append(d)
    n = upsert_many(col, docs)
    set_state(db, src, edit_date=edit, rows=len(rows), upserted=n)
    return {"source": src, "pulled": len(rows), "upserted": n}


def refresh_vancouver(col, db, workdir="/tmp/bizapi"):
    src = "vancouver"
    Path(workdir).mkdir(exist_ok=True)
    dataset_api = "https://opendata.vancouver.ca/api/explore/v2.1/catalog/datasets/business-licences"
    st = get_state(db, src)
    meta = get_json(dataset_api + "?select=modified", timeout=60)
    modified = str((meta.get("modified") or ""))
    if st.get("modified") and modified and st["modified"] == modified:
        return {"source": src, "skipped": True, "note": f"dataset unchanged ({modified})"}
    csv_url = "https://opendata.vancouver.ca/api/explore/v2.1/catalog/datasets/business-licences/exports/csv?delimiter=%3B"
    path = Path(workdir) / "business-licences.csv"
    req = urlreq.Request(csv_url, headers=UA)
    with urlreq.urlopen(req, timeout=600) as resp, open(path, "wb") as f:
        f.write(resp.read())
    rows_n = 0
    from collections import Counter
    counter = Counter()
    for chunk in pd.read_csv(path, sep=";", encoding="utf-8-sig", chunksize=5000, dtype=str, keep_default_na=False):
        docs = []
        for _, row in chunk.iterrows():
            rows_n += 1
            fy = int(row["FOLDERYEAR"]) + 2000 if row["FOLDERYEAR"] else None
            lic = row["LicenceNumber"]
            k = key("Vancouver", row["LicenceRSN"], lic, str(fy))
            counter[k] += 1
            if counter[k] > 1:
                continue
            status = row["Status"]
            expired = parse_dt(row["ExpiredDate"])
            d = base_doc("Vancouver", "opendata:vancouver", "https://opendata.vancouver.ca/explore/dataset/business-licences/", k)
            d.update({
                "licence_number": lic, "licence_year": fy,
                "business_name": (row["BusinessName"] or "").strip() or None,
                "dba_name": (row["BusinessTradeName"] or "").strip() or None,
                "status": status,
                "is_active": status in ("Issued", "Pending") and (not expired or expired >= TODAY.date().isoformat()),
                "business_type": (row["BusinessType"] or "").strip() or None,
                "business_subtype": (row["BusinessSubType"] or "").strip() or None,
                "unit": (row["Unit"] or "").strip() or None,
                "unit_type": (row["UnitType"] or "").strip() or None,
                "house": (row["House"] or "").strip() or None,
                "street": (row["Street"] or "").strip() or None,
                "city": (row["City"] or "").strip() or None,
                "province": (row["Province"] or "").strip() or None,
                "country": (row["Country"] or "").strip() or None,
                "postal_code": (row["PostalCode"] or "").strip() or None,
                "local_area": (row["LocalArea"] or "").strip() or None,
                "issued_date": parse_dt(row["IssuedDate"]),
                "expired_date": expired,
            })
            try:
                d["employees"] = float(row["NumberofEmployees"]) if row["NumberofEmployees"] else None
            except (ValueError, TypeError):
                pass
            d["address"] = make_address([d["unit"], d["house"], d["street"], d["city"], d["province"], d["postal_code"]])
            try:
                gp = json.loads(row["geo_point_2d"]) if row.get("geo_point_2d") else None
                if gp:
                    d["lon"], d["lat"] = gp.get("lon"), gp.get("lat")
            except (json.JSONDecodeError, AttributeError):
                pass
            docs.append(d)
        upsert_many(col, docs)
    set_state(db, src, modified=modified, rows=rows_n)
    return {"source": src, "pulled": rows_n, "upserted": rows_n}


def refresh_dnv(col, db):
    src = "dnv"
    base = "https://app.dnv.org/dnv_search/api/v1/businesslicencesearch/query/"
    st = get_state(db, src)
    streets_path = Path("/tmp/bizapi/dnv_street_names.json")
    streets_path.parent.mkdir(exist_ok=True)
    streets = json.loads(streets_path.read_text()) if streets_path.exists() else None
    if not streets:
        d = get_json("https://geoweb.dnv.org/arcgis/rest/services/Data_CommonQueryLayers/MapServer/2/query?where=1%3D1&outFields=Name&returnDistinctValues=true&returnGeometry=false&f=json")
        streets = sorted({f["attributes"]["Name"].strip() for f in d.get("features", []) if f["attributes"].get("Name")})
        streets_path.write_text(json.dumps(streets))
    streets = [s for s in streets if len(s) >= 3]
    by_id = {}
    for s in streets:
        try:
            data = get_json(base + urlparse.quote(s), timeout=60)
        except Exception as e:  # noqa: BLE001
            log.warning("dnv street %s failed: %s", s, e)
            continue
        for r in data:
            by_id[r["caseNumber"]] = r
        polite_sleep()
    docs = []
    for r in by_id.values():
        lic = r.get("caseNumber")
        k = key("District of North Vancouver", str(lic), str(r.get("taxYear")))
        status = (r.get("status") or "").strip() or None
        d = base_doc("District of North Vancouver", "dnv_lookup_api", "https://www.dnv.org/business-development/look-up-a-business-licence", k)
        d.update({
            "licence_number": lic, "licence_year": r.get("taxYear"),
            "business_name": (r.get("businessName") or "").strip() or None,
            "status": status,
            "is_active": status in ("Issued", "Active", "Renewal Pending"),
            "business_type": (r.get("classification") or "").strip() or None,
            "address": (r.get("address") or "").strip() or None,
            "street": (r.get("address") or "").strip() or None,
            "city": "North Vancouver (District)",
            "note": "Inter-Municipal" if r.get("imbl") else None,
        })
        docs.append(d)
    n = upsert_many(col, docs)
    set_state(db, src, rows=len(by_id), upserted=n)
    return {"source": src, "pulled": len(by_id), "upserted": n}


CNV_BASE = "https://www.cnv.org/-/media/City-of-North-Vancouver/Documents/Business-Licences/Monthly-Update-of-New-Businesses"


def _pdf_extract_rows(pdf_bytes):
    """Parse CNV monthly licence PDFs: fixed 4 columns (name/dba/address/description),
    boundaries taken from each page's header row."""
    try:
        import io
        import pdfplumber
        rows = []
        skip_re = re.compile(r"^(Page \d+ of|CITY OF NORTH|BUSINESS LICENCES|BUSINESS NAME|ISSUED|as of)", re.I)
        with pdfplumber.open(io.BytesIO(pdf_bytes)) as pdf:
            for page in pdf.pages:
                words = page.extract_words()
                hdr = next((w for w in words if w["text"] == "NAME" and w["x0"] < 120), None)
                if not hdr:
                    continue
                hw = [w for w in words if abs(w["top"] - hdr["top"]) < 3]
                b2 = next((w["x0"] for w in hw if w["text"] == "DBA"), None)
                b3 = next((w["x0"] for w in hw if w["text"] == "ADDRESS"), None)
                b4 = next((w["x0"] for w in hw if w["text"] == "DESCRIPTION"), None)
                if not all((b2, b3, b4)):
                    continue
                body = [w for w in words if w["top"] > hdr["top"] + 2]
                lines = {}
                for w in body:
                    lines.setdefault(round(w["top"] / 3), []).append(w)
                cur = ["", "", "", ""]

                def flush():
                    if cur[0] and not skip_re.search(cur[0]):
                        rows.append([c.strip() for c in cur])

                for k in sorted(lines):
                    ws = sorted(lines[k], key=lambda w: w["x0"])
                    if ws[0]["x0"] < b2 - 2:
                        flush()
                        cur = ["", "", "", ""]
                    for w in ws:
                        if w["x0"] < b2:
                            c = 0
                        elif w["x0"] < b3:
                            c = 1
                        elif w["x0"] < b4:
                            c = 2
                        else:
                            c = 3
                        cur[c] = (cur[c] + " " + w["text"]).strip() if cur[c] else w["text"]
                flush()
        return rows
    except Exception as e:  # noqa: BLE001
        log.warning("cnv pdf parse failed: %s", e)
        return []


def refresh_cnv(col, db, workdir="/tmp/bizapi"):
    src = "cnv_monthly"
    page_url = "https://www.cnv.org/Business-Development/Business-Licences/monthly-update-of-new-businesses"
    st = get_state(db, src)
    seen_links = set(st.get("seen_links", []))
    html = get_text(page_url)
    raw_links = set(re.findall(r'href="(/-/media/City-of-North-Vancouver/Documents/Business-Licences/Monthly-Update-of-New-Businesses/[^"]+\.pdf)"', html, re.I))
    # CNV serves the same links with different percent-encodings between loads:
    # compare on decoded, lowercased path; store one canonical form.
    canon = {urlparse.unquote(l).lower(): l for l in raw_links}
    seen_canon = {urlparse.unquote(l).lower() for l in seen_links}
    new_links = [c for c in canon if c not in seen_canon]
    if not new_links:
        set_state(db, src, seen_links=list(seen_links))
        return {"source": src, "skipped": True, "note": f"no new monthly PDFs ({len(seen_canon)} known)"}
    parsed = 0
    docs = []
    downloaded_ok = []
    for c in sorted(new_links):
        link = canon[c]
        try:
            pdf_bytes = get_text("https://www.cnv.org" + urlparse.quote(link, safe="/%"))
        except Exception as e:  # noqa: BLE001
            log.warning("cnv pdf download failed %s: %s", link, e)
            continue  # NOT marked seen - retried next run
        downloaded_ok.append(link)
        residency = "non-resident" if "non-resident" in link.lower() else "resident"
        for cells in _pdf_extract_rows(pdf_bytes):
            if len(cells) < 3 or not cells[0]:
                continue
            k = key("City of North Vancouver", link, "|".join(cells[:4]))
            d = base_doc("City of North Vancouver", link, page_url, k)
            d.update({
                "business_name": cells[0] or None,
                "dba_name": cells[1] if len(cells) > 1 else None,
                "address": cells[2] if len(cells) > 2 else None,
                "street": cells[2] if len(cells) > 2 else None,
                "business_type": cells[3] if len(cells) > 3 else None,
                "residency": residency,
                "status": "Issued", "is_active": True,
                "note": "New licence (monthly update PDF)",
            })
            docs.append(d)
            parsed += 1
        seen_links.update(urlparse.unquote(l).lower() for l in downloaded_ok)
    n = upsert_many(col, docs)
    set_state(db, src, seen_links=list(seen_links), rows=parsed, upserted=n)
    return {"source": src, "pulled": parsed, "upserted": n,
            "note": f"{len(downloaded_ok)}/{len(new_links)} PDFs parsed OK"}


def refresh_richmond(col, db, workdir="/tmp/bizapi"):
    """Richmond publishes via ASP.NET postback; attempt automated download, else skip with a manual note."""
    src = "richmond"
    sess = requests.Session()
    sess.headers.update(UA)
    page_url = "https://richmond.ca/business-development/resources/business-directory/BDdownload.aspx"
    r = sess.get(page_url, timeout=60)
    if r.status_code != 200:
        return {"source": src, "skipped": True, "note": f"page {r.status_code} - manual download needed"}
    import re as _re
    vs = _re.search(r'name="__VIEWSTATE"[^>]*value="([^"]*)"', r.text)
    vg = _re.search(r'name="__VIEWSTATEGENERATOR"[^>]*value="([^"]*)"', r.text)
    ev = _re.search(r'name="__EVENTVALIDATION"[^>]*value="([^"]*)"', r.text)
    if not vs:
        return {"source": src, "skipped": True, "note": "no viewstate - manual download needed"}
    Path(workdir).mkdir(exist_ok=True)
    total = 0
    for target, fname in [("ctl00$main$btnRichmondBased", "Richmond_Based_Businesses.csv"),
                          ("ctl00$main$btnNonResidential", "Non_Residential_Businesses.csv")]:
        data = {
            "__VIEWSTATE": vs.group(1),
            "__VIEWSTATEGENERATOR": vg.group(1) if vg else "",
            "__EVENTVALIDATION": ev.group(1) if ev else "",
            "__EVENTTARGET": target, "__EVENTARGUMENT": "",
        }
        r2 = sess.post(page_url, data=data, timeout=180)
        ctype = r2.headers.get("Content-Type", "")
        if "csv" not in ctype and "excel" not in ctype and "octet" not in ctype:
            total = None
            break
        path = Path(workdir) / fname
        path.write_bytes(r2.content)
        _ingest_richmond_csv(col, path, fname)
        total += len(r2.content)
    if total is None:
        return {"source": src, "skipped": True, "note": "postback did not return a file - manual download needed"}
    set_state(db, src, rows=total)
    return {"source": src, "pulled": total, "upserted": total, "note": "postback download OK"}


def _ingest_richmond_csv(col, path, fname):
    import csv as _csv
    residency = "resident" if "Based" in fname else "non-resident"
    ops = []
    seen = set()
    with open(path, encoding="utf-8-sig", errors="replace") as f:
        for row in _csv.DictReader(f):
            name = (row.get("BusinessName") or "").strip()
            if not name:
                continue
            addr = (row.get("Address") or "").strip() or None
            k = key("Richmond", name, addr or "", row.get("Phone") or "")
            if k in seen:
                continue
            seen.add(k)
            d = base_doc("Richmond", fname, "https://richmond.ca/business-development/resources/business-directory/", k)
            d.update({
                "business_name": name,
                "status": "Issued", "is_active": True,
                "business_type": (row.get("BusinessType") or "").strip() or None,
                "business_subtype": (row.get("BusinessDescription") or "").strip() or None,
                "residency": residency,
                "home_occupied": (row.get("HomeOccupied") or "").strip().upper() == "YES" or None,
                "address": addr,
                "employees": float(row["FullTime"]) if (row.get("FullTime") or "").strip().isdigit() else None,
            })
            ph = (row.get("Phone") or "").strip()
            if ph:
                d["phones"] = [ph]
            ops.append(UpdateOne({"_key": k}, {"$set": d}, upsert=True))
            if len(ops) >= 4000:
                flush(col, ops)
    flush(col, ops)


ALL_SOURCES = {
    "vancouver": refresh_vancouver,
    "burnaby": refresh_burnaby,
    "surrey": refresh_surrey,
    "coquitlam": refresh_coquitlam,
    "newwestminster": refresh_newwest,
    "portmoody": refresh_portmoody,
    "langley_township": refresh_langley_township,
    "mapleridge": refresh_mapleridge,
    "westvancouver": refresh_westvancouver,
    "dnv": refresh_dnv,
    "cnv_monthly": refresh_cnv,
    "richmond": refresh_richmond,
    "langley_city": None,  # requires an interactive browser session (CityViz app) - run manually
}

# which municipalities each source owns - used to measure its harvest
SOURCE_MUNICIPALITIES = {
    "vancouver": ["Vancouver"],
    "burnaby": ["Burnaby"],
    "surrey": ["Surrey"],
    "coquitlam": ["Coquitlam"],
    "newwestminster": ["New Westminster"],
    "portmoody": ["Port Moody"],
    "langley_township": ["Langley Township"],
    "mapleridge": ["Maple Ridge"],
    "westvancouver": ["West Vancouver"],
    "dnv": ["District of North Vancouver"],
    "cnv_monthly": ["City of North Vancouver"],
    "richmond": ["Richmond"],
    "langley_city": ["Langley City"],
}

HARVEST_FIELDS = ("docs", "active", "phones", "emails", "websites")


def snapshot(c, municipalities):
    """Count docs / active / contact coverage for the given municipalities."""
    res = list(c.aggregate([
        {"$match": {"municipality": {"$in": municipalities}}},
        {"$group": {"_id": None,
                    "docs": {"$sum": 1},
                    "active": {"$sum": {"$cond": ["$is_active", 1, 0]}},
                    "phones": {"$sum": {"$cond": [{"$gt": [{"$size": {"$ifNull": ["$phones", []]}}, 0]}, 1, 0]}},
                    "emails": {"$sum": {"$cond": [{"$gt": [{"$size": {"$ifNull": ["$emails", []]}}, 0]}, 1, 0]}},
                    "websites": {"$sum": {"$cond": [{"$and": [
                        {"$ifNull": ["$website", False]}, {"$ne": ["$website", ""]}]}, 1, 0]}}}},
    ]))
    r = res[0] if res else {}
    r.pop("_id", None)
    return r


def harvest_delta(before, after):
    return {f"new_{k}": after.get(k, 0) - before.get(k, 0) for k in HARVEST_FIELDS}


_REFRESH_LOCK = threading.Lock()


def run_refresh(source: str | None = None, trigger: str = "manual") -> dict:
    """Refresh one or all sources. Every run is recorded in refresh_runs with
    per-source harvest analytics (new docs, active, phones, emails, websites)."""
    if not _REFRESH_LOCK.acquire(blocking=False):
        return {"error": "another refresh is already running", "totals": {}}
    try:
        return _run_refresh_impl(source, trigger)
    finally:
        _REFRESH_LOCK.release()


def _run_refresh_impl(source: str | None = None, trigger: str = "manual") -> dict:
    client = MongoClient(MONGO_URI, serverSelectionTimeoutMS=5000)
    col = client[DB_NAME][COLLECTION]
    db = client[DB_NAME]
    runs = db["refresh_runs"]
    names = [source] if source else list(ALL_SOURCES)
    started = datetime.now(timezone.utc)
    source_results = []
    for name in names:
        muns = SOURCE_MUNICIPALITIES.get(name, [])
        before = snapshot(col, muns)
        fn = ALL_SOURCES.get(name)
        t0 = time.time()
        if fn is None:
            res = {"source": name, "skipped": True,
                   "note": "manual source (interactive browser or postback) - not automated"}
        else:
            try:
                res = fn(col, db)
                log.info("refresh %s: %s", name, res)
            except Exception as e:  # noqa: BLE001
                log.exception("refresh %s failed", name)
                res = {"source": name, "error": str(e)[:300]}
        res["seconds"] = round(time.time() - t0, 1)
        after = snapshot(col, muns)
        res.update(harvest_delta(before, after))
        res["in_db_after"] = after
        source_results.append(res)
        polite_sleep()

    finished = datetime.now(timezone.utc)
    def _sum(field):
        return sum(r.get(field, 0) or 0 for r in source_results)
    totals = {
        "pulled": _sum("pulled"),
        "upserted": _sum("upserted"),
        "new_docs": _sum("new_docs"),
        "new_active": _sum("new_active"),
        "new_phones": _sum("new_phones"),
        "new_emails": _sum("new_emails"),
        "new_websites": _sum("new_websites"),
        "skipped": sum(1 for r in source_results if r.get("skipped")),
        "errors": sum(1 for r in source_results if r.get("error")),
    }
    all_muns = sorted({m for ms in SOURCE_MUNICIPALITIES.values() for m in ms})
    run_doc = {
        "started_at": started,
        "finished_at": finished,
        "duration_s": round((finished - started).total_seconds(), 1),
        "trigger": trigger,
        "sources_run": names,
        "totals": totals,
        "sources": source_results,
        "db_totals_after": snapshot(col, all_muns),
    }
    runs.insert_one(run_doc)
    run_doc["_id"] = str(run_doc.pop("_id"))
    client.close()
    return run_doc
