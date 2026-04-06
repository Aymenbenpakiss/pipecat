#
# VoiceRQ — Full Voice AI Platform (Vapi/Retell-style)
#

import asyncio
import csv
import hashlib
import io
import json
import os
import secrets
import sys
from collections import deque
from datetime import datetime, timedelta
from pathlib import Path
from typing import List, Optional

import uvicorn
from dotenv import load_dotenv
from fastapi import Depends, FastAPI, File, Request, UploadFile, WebSocket
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import HTMLResponse
from loguru import logger
from pydantic import BaseModel
from sqlalchemy import func
from sqlalchemy.orm import Session

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "src"))

from agent import AgentConfig, agent_config, run_twilio_bot  # noqa: E402
from models import (  # noqa: E402
    ApiKey,
    Assistant,
    CallLog,
    Campaign,
    CampaignLead,
    KnowledgeBase,
    Lead,
    PhoneNumber,
    Webhook,
    get_db,
    init_db,
)
from monitor import router as monitor_router  # noqa: E402
from outbound import router as outbound_router  # noqa: E402

env_path = Path(__file__).resolve().parent.parent / ".env"
load_dotenv(env_path, override=True)

# Redis
redis_client = None
try:
    import redis

    redis_url = os.getenv("REDIS_URL", os.getenv("REDIS_PUBLIC_URL", ""))
    if redis_url:
        redis_client = redis.from_url(redis_url, decode_responses=True)
        redis_client.ping()
        logger.info("Redis connected")
except Exception as e:
    logger.warning(f"Redis not available: {e}")

app = FastAPI(title="VoiceRQ Platform")
app.add_middleware(CORSMiddleware, allow_origins=["*"], allow_methods=["*"], allow_headers=["*"])
app.include_router(outbound_router)
app.include_router(monitor_router)

agent_status = {
    "running": False,
    "calls_handled": 0,
    "current_call": None,
    "started_at": None,
    "last_error": None,
}
log_buffer: deque = deque(maxlen=500)
twilio_proxy: Optional[str] = None


def _log(level: str, msg: str):
    ts = datetime.utcnow().strftime("%H:%M:%S")
    log_buffer.append({"ts": ts, "level": level, "msg": msg})
    getattr(logger, level.lower(), logger.info)(msg)


@app.on_event("startup")
async def startup():
    try:
        init_db()
        _log("INFO", "Database initialized")
    except Exception as e:
        _log("ERROR", f"DB init failed: {e}")


# ===========================================================================
# PYDANTIC MODELS
# ===========================================================================
class AssistantCreate(BaseModel):
    name: str
    description: str = ""
    llm_provider: str = "openai"
    llm_model: str = "gpt-4o-mini"
    system_prompt: str = ""
    temperature: float = 0.7
    max_tokens: int = 250
    voice_provider: str = "cartesia"
    voice_id: str = "71a7ad14-091c-4e8e-a314-022ece01c121"
    voice_name: str = "British Reading Lady"
    language: str = "en"
    stt_provider: str = "deepgram"
    greeting: str = ""
    end_call_message: str = ""
    max_duration_seconds: int = 600
    silence_timeout_seconds: int = 30
    enable_recording: bool = True
    enable_transcription: bool = True
    webhook_url: str = ""


class AssistantUpdate(BaseModel):
    name: Optional[str] = None
    description: Optional[str] = None
    status: Optional[str] = None
    llm_model: Optional[str] = None
    system_prompt: Optional[str] = None
    temperature: Optional[float] = None
    max_tokens: Optional[int] = None
    voice_id: Optional[str] = None
    voice_name: Optional[str] = None
    language: Optional[str] = None
    greeting: Optional[str] = None
    end_call_message: Optional[str] = None
    max_duration_seconds: Optional[int] = None
    silence_timeout_seconds: Optional[int] = None
    enable_recording: Optional[bool] = None
    webhook_url: Optional[str] = None
    knowledge_base_id: Optional[int] = None


class PhoneNumberCreate(BaseModel):
    number: str
    friendly_name: str = ""
    provider: str = "twilio"
    direction: str = "both"
    assistant_id: Optional[int] = None


class LeadCreate(BaseModel):
    first_name: str
    last_name: str = ""
    phone: str
    email: str = ""
    company: str = ""
    title: str = ""
    source: str = "manual"
    notes: str = ""
    tags: str = ""


class LeadUpdate(BaseModel):
    first_name: Optional[str] = None
    last_name: Optional[str] = None
    phone: Optional[str] = None
    email: Optional[str] = None
    company: Optional[str] = None
    status: Optional[str] = None
    score: Optional[int] = None
    notes: Optional[str] = None
    tags: Optional[str] = None


class CampaignCreate(BaseModel):
    name: str
    description: str = ""
    campaign_type: str = "outbound"
    assistant_id: Optional[int] = None
    phone_number_id: Optional[int] = None
    call_window_start: str = "09:00"
    call_window_end: str = "17:00"
    timezone: str = "US/Eastern"
    max_concurrent_calls: int = 5
    max_calls_per_day: int = 100
    retry_attempts: int = 2


class CampaignUpdate(BaseModel):
    name: Optional[str] = None
    description: Optional[str] = None
    status: Optional[str] = None
    assistant_id: Optional[int] = None
    max_calls_per_day: Optional[int] = None


class KBCreate(BaseModel):
    name: str
    description: str = ""
    kb_type: str = "text"
    content: str = ""
    url: str = ""


class WebhookCreate(BaseModel):
    name: str
    url: str
    events: str = "call.started,call.ended"


class ApiKeysPayload(BaseModel):
    deepgram_api_key: Optional[str] = None
    openai_api_key: Optional[str] = None
    cartesia_api_key: Optional[str] = None
    twilio_account_sid: Optional[str] = None
    twilio_auth_token: Optional[str] = None


class AgentConfigPayload(BaseModel):
    system_prompt: Optional[str] = None
    voice_id: Optional[str] = None
    llm_model: Optional[str] = None
    greeting: Optional[str] = None


class TwilioSetupPayload(BaseModel):
    proxy_host: str


class CampaignLeadAssign(BaseModel):
    lead_ids: List[int]


def _serialize(obj, fields):
    r = {}
    for f in fields:
        v = getattr(obj, f, None)
        if isinstance(v, datetime):
            v = v.isoformat()
        r[f] = v
    return r


# ===========================================================================
# DASHBOARD UI
# ===========================================================================
@app.get("/", response_class=HTMLResponse)
async def serve_dashboard():
    html_path = Path(__file__).parent / "templates" / "index.html"
    return HTMLResponse(content=html_path.read_text(encoding="utf-8"))


# ===========================================================================
# PLATFORM STATUS
# ===========================================================================
def _check_worker_health() -> dict:
    """Check if campaign worker is alive via Redis heartbeat."""
    if not redis_client:
        return {"status": "unknown", "reason": "redis_unavailable"}
    try:
        heartbeat = redis_client.get("worker:heartbeat")
        if heartbeat:
            return {"status": "online"}
        return {"status": "offline"}
    except Exception:
        return {"status": "unknown"}


@app.get("/api/status")
async def get_status(db: Session = Depends(get_db)):
    return {
        "agent": agent_status,
        "config": agent_config.to_dict(),
        "proxy": twilio_proxy,
        "keys_configured": {
            "deepgram": bool(os.getenv("DEEPGRAM_API_KEY"))
            and os.getenv("DEEPGRAM_API_KEY") != "CHANGE_ME",
            "openai": bool(os.getenv("OPENAI_API_KEY"))
            and os.getenv("OPENAI_API_KEY") != "CHANGE_ME",
            "cartesia": bool(os.getenv("CARTESIA_API_KEY"))
            and os.getenv("CARTESIA_API_KEY") != "CHANGE_ME",
            "twilio_sid": bool(os.getenv("TWILIO_ACCOUNT_SID"))
            and os.getenv("TWILIO_ACCOUNT_SID") != "CHANGE_ME",
            "twilio_token": bool(os.getenv("TWILIO_AUTH_TOKEN"))
            and os.getenv("TWILIO_AUTH_TOKEN") != "CHANGE_ME",
        },
        "db": {
            "assistants": db.query(Assistant).count(),
            "phone_numbers": db.query(PhoneNumber).count(),
            "calls": db.query(CallLog).count(),
            "leads": db.query(Lead).count(),
            "campaigns": db.query(Campaign).count(),
            "knowledge_bases": db.query(KnowledgeBase).count(),
        },
        "redis": redis_client is not None,
        "worker": _check_worker_health(),
    }


# ===========================================================================
# ANALYTICS / DASHBOARD STATS
# ===========================================================================
@app.get("/api/analytics")
async def get_analytics(db: Session = Depends(get_db)):
    total_calls = db.query(CallLog).count()
    completed = db.query(CallLog).filter(CallLog.status == "completed").count()
    failed = db.query(CallLog).filter(CallLog.status == "failed").count()
    avg_dur = (
        db.query(func.avg(CallLog.duration_seconds)).filter(CallLog.status == "completed").scalar()
        or 0
    )
    total_cost = db.query(func.sum(CallLog.cost)).scalar() or 0
    total_leads = db.query(Lead).count()
    new_leads = db.query(Lead).filter(Lead.status == "new").count()
    contacted = db.query(Lead).filter(Lead.status == "contacted").count()
    qualified = db.query(Lead).filter(Lead.status == "qualified").count()
    converted = db.query(Lead).filter(Lead.status == "converted").count()
    active_campaigns = db.query(Campaign).filter(Campaign.status == "active").count()
    active_assistants = db.query(Assistant).filter(Assistant.status == "active").count()

    # Recent call trend (last 7 days)
    daily_calls = []
    for i in range(7):
        day = datetime.utcnow() - timedelta(days=6 - i)
        start = day.replace(hour=0, minute=0, second=0)
        end = day.replace(hour=23, minute=59, second=59)
        count = (
            db.query(CallLog).filter(CallLog.started_at >= start, CallLog.started_at <= end).count()
        )
        daily_calls.append({"date": start.strftime("%m/%d"), "calls": count})

    # Sentiment breakdown
    pos = db.query(CallLog).filter(CallLog.sentiment == "positive").count()
    neu = db.query(CallLog).filter(CallLog.sentiment == "neutral").count()
    neg = db.query(CallLog).filter(CallLog.sentiment == "negative").count()

    # Outcome breakdown
    outcomes = {}
    for row in db.query(CallLog.outcome, func.count(CallLog.id)).group_by(CallLog.outcome).all():
        if row[0]:
            outcomes[row[0]] = row[1]

    return {
        "overview": {
            "total_calls": total_calls,
            "completed_calls": completed,
            "failed_calls": failed,
            "avg_duration": round(avg_dur, 1),
            "total_cost": round(total_cost, 2),
            "success_rate": round(completed / max(total_calls, 1) * 100, 1),
        },
        "leads": {
            "total": total_leads,
            "new": new_leads,
            "contacted": contacted,
            "qualified": qualified,
            "converted": converted,
            "conversion_rate": round(converted / max(total_leads, 1) * 100, 1),
        },
        "campaigns": {"active": active_campaigns, "total": db.query(Campaign).count()},
        "assistants": {"active": active_assistants, "total": db.query(Assistant).count()},
        "daily_calls": daily_calls,
        "sentiment": {"positive": pos, "neutral": neu, "negative": neg},
        "outcomes": outcomes,
    }


# ===========================================================================
# ASSISTANTS CRUD
# ===========================================================================
@app.get("/api/assistants")
async def list_assistants(db: Session = Depends(get_db)):
    items = db.query(Assistant).order_by(Assistant.created_at.desc()).all()
    fields = [
        "id",
        "name",
        "description",
        "status",
        "llm_provider",
        "llm_model",
        "system_prompt",
        "temperature",
        "max_tokens",
        "voice_provider",
        "voice_id",
        "voice_name",
        "language",
        "stt_provider",
        "greeting",
        "end_call_message",
        "max_duration_seconds",
        "silence_timeout_seconds",
        "enable_recording",
        "enable_transcription",
        "webhook_url",
        "knowledge_base_id",
        "total_calls",
        "avg_duration",
        "success_rate",
        "created_at",
    ]
    return {"assistants": [_serialize(a, fields) for a in items]}


@app.post("/api/assistants")
async def create_assistant(p: AssistantCreate, db: Session = Depends(get_db)):
    a = Assistant(**p.model_dump())
    db.add(a)
    db.commit()
    db.refresh(a)
    _log("INFO", f"Assistant created: {a.name}")
    return {"id": a.id}


@app.put("/api/assistants/{aid}")
async def update_assistant(aid: int, p: AssistantUpdate, db: Session = Depends(get_db)):
    a = db.query(Assistant).filter(Assistant.id == aid).first()
    if not a:
        return {"error": "Not found"}
    for k, v in p.model_dump(exclude_none=True).items():
        setattr(a, k, v)
    db.commit()
    return {"id": a.id, "status": "updated"}


@app.delete("/api/assistants/{aid}")
async def delete_assistant(aid: int, db: Session = Depends(get_db)):
    a = db.query(Assistant).filter(Assistant.id == aid).first()
    if not a:
        return {"error": "Not found"}
    db.delete(a)
    db.commit()
    return {"status": "deleted"}


# ===========================================================================
# PHONE NUMBERS
# ===========================================================================
@app.get("/api/phone-numbers")
async def list_phone_numbers(db: Session = Depends(get_db)):
    items = db.query(PhoneNumber).order_by(PhoneNumber.created_at.desc()).all()
    result = []
    for p in items:
        d = _serialize(
            p,
            [
                "id",
                "number",
                "friendly_name",
                "provider",
                "status",
                "direction",
                "assistant_id",
                "total_calls",
                "created_at",
            ],
        )
        if p.assistant:
            d["assistant_name"] = p.assistant.name
        else:
            d["assistant_name"] = ""
        result.append(d)
    return {"phone_numbers": result}


@app.post("/api/phone-numbers")
async def create_phone_number(p: PhoneNumberCreate, db: Session = Depends(get_db)):
    pn = PhoneNumber(**p.model_dump())
    db.add(pn)
    db.commit()
    db.refresh(pn)
    _log("INFO", f"Phone number added: {pn.number}")
    return {"id": pn.id}


@app.put("/api/phone-numbers/{pid}")
async def update_phone_number(
    pid: int,
    assistant_id: Optional[int] = None,
    status: Optional[str] = None,
    db: Session = Depends(get_db),
):
    pn = db.query(PhoneNumber).filter(PhoneNumber.id == pid).first()
    if not pn:
        return {"error": "Not found"}
    if assistant_id is not None:
        pn.assistant_id = assistant_id
    if status is not None:
        pn.status = status
    db.commit()
    return {"status": "updated"}


@app.delete("/api/phone-numbers/{pid}")
async def delete_phone_number(pid: int, db: Session = Depends(get_db)):
    pn = db.query(PhoneNumber).filter(PhoneNumber.id == pid).first()
    if not pn:
        return {"error": "Not found"}
    db.delete(pn)
    db.commit()
    return {"status": "deleted"}


# ===========================================================================
# CALL LOGS
# ===========================================================================
@app.get("/api/calls")
async def list_calls(
    skip: int = 0,
    limit: int = 50,
    status: Optional[str] = None,
    assistant_id: Optional[int] = None,
    db: Session = Depends(get_db),
):
    q = db.query(CallLog)
    if status:
        q = q.filter(CallLog.status == status)
    if assistant_id:
        q = q.filter(CallLog.assistant_id == assistant_id)
    total = q.count()
    calls = q.order_by(CallLog.started_at.desc()).offset(skip).limit(limit).all()
    result = []
    for c in calls:
        d = _serialize(
            c,
            [
                "id",
                "call_id",
                "assistant_id",
                "direction",
                "from_number",
                "to_number",
                "status",
                "started_at",
                "ended_at",
                "duration_seconds",
                "transcript",
                "summary",
                "recording_url",
                "sentiment",
                "outcome",
                "disposition",
                "customer_satisfaction",
                "cost",
                "error_message",
            ],
        )
        d["assistant_name"] = c.assistant.name if c.assistant else ""
        d["lead_name"] = f"{c.lead.first_name} {c.lead.last_name}".strip() if c.lead else ""
        result.append(d)
    return {"total": total, "calls": result}


@app.get("/api/calls/{cid}")
async def get_call(cid: int, db: Session = Depends(get_db)):
    c = db.query(CallLog).filter(CallLog.id == cid).first()
    if not c:
        return {"error": "Not found"}
    d = _serialize(
        c,
        [
            "id",
            "call_id",
            "assistant_id",
            "direction",
            "from_number",
            "to_number",
            "status",
            "started_at",
            "answered_at",
            "ended_at",
            "duration_seconds",
            "transcript",
            "summary",
            "recording_url",
            "sentiment",
            "outcome",
            "disposition",
            "customer_satisfaction",
            "cost",
            "cost_breakdown",
            "error_message",
            "metadata_json",
        ],
    )
    return d


# ===========================================================================
# LEADS / CONTACTS
# ===========================================================================
@app.get("/api/leads")
async def list_leads(
    status: Optional[str] = None,
    search: Optional[str] = None,
    skip: int = 0,
    limit: int = 50,
    db: Session = Depends(get_db),
):
    q = db.query(Lead)
    if status:
        q = q.filter(Lead.status == status)
    if search:
        p = f"%{search}%"
        q = q.filter(
            (Lead.first_name.ilike(p))
            | (Lead.last_name.ilike(p))
            | (Lead.phone.ilike(p))
            | (Lead.email.ilike(p))
            | (Lead.company.ilike(p))
        )
    total = q.count()
    leads = q.order_by(Lead.created_at.desc()).offset(skip).limit(limit).all()
    fields = [
        "id",
        "first_name",
        "last_name",
        "phone",
        "email",
        "company",
        "title",
        "source",
        "status",
        "score",
        "notes",
        "tags",
        "total_calls",
        "last_contacted",
        "created_at",
    ]
    return {"total": total, "leads": [_serialize(l, fields) for l in leads]}


@app.post("/api/leads")
async def create_lead(p: LeadCreate, db: Session = Depends(get_db)):
    l = Lead(**p.model_dump())
    db.add(l)
    db.commit()
    db.refresh(l)
    return {"id": l.id}


@app.put("/api/leads/{lid}")
async def update_lead(lid: int, p: LeadUpdate, db: Session = Depends(get_db)):
    l = db.query(Lead).filter(Lead.id == lid).first()
    if not l:
        return {"error": "Not found"}
    for k, v in p.model_dump(exclude_none=True).items():
        setattr(l, k, v)
    db.commit()
    return {"id": l.id, "status": "updated"}


@app.delete("/api/leads/{lid}")
async def delete_lead(lid: int, db: Session = Depends(get_db)):
    l = db.query(Lead).filter(Lead.id == lid).first()
    if not l:
        return {"error": "Not found"}
    db.delete(l)
    db.commit()
    return {"status": "deleted"}


@app.post("/api/leads/import")
async def import_leads(file: UploadFile = File(...), db: Session = Depends(get_db)):
    content = await file.read()
    text = content.decode("utf-8-sig")
    reader = csv.DictReader(io.StringIO(text))
    count = 0
    for row in reader:
        l = Lead(
            first_name=row.get("first_name", row.get("First Name", row.get("name", ""))).strip(),
            last_name=row.get("last_name", row.get("Last Name", "")).strip(),
            phone=row.get("phone", row.get("Phone", row.get("phone_number", ""))).strip(),
            email=row.get("email", row.get("Email", "")).strip(),
            company=row.get("company", row.get("Company", "")).strip(),
            title=row.get("title", row.get("Title", "")).strip(),
            source="import",
        )
        if l.phone:
            db.add(l)
            count += 1
    db.commit()
    _log("INFO", f"Imported {count} leads")
    return {"imported": count}


@app.get("/api/leads/{lid}/detail")
async def get_lead_detail(lid: int, db: Session = Depends(get_db)):
    """Full lead detail with call history and campaign memberships."""
    l = db.query(Lead).filter(Lead.id == lid).first()
    if not l:
        return {"error": "Not found"}

    fields = [
        "id",
        "first_name",
        "last_name",
        "phone",
        "email",
        "company",
        "title",
        "source",
        "status",
        "score",
        "notes",
        "tags",
        "total_calls",
        "last_contacted",
        "created_at",
        "updated_at",
    ]
    lead_data = _serialize(l, fields)

    # Call history
    calls = (
        db.query(CallLog)
        .filter(CallLog.lead_id == lid)
        .order_by(CallLog.started_at.desc())
        .limit(50)
        .all()
    )
    call_fields = [
        "id",
        "call_id",
        "assistant_id",
        "direction",
        "from_number",
        "to_number",
        "status",
        "started_at",
        "ended_at",
        "duration_seconds",
        "transcript",
        "summary",
        "sentiment",
        "outcome",
        "cost",
    ]
    lead_data["calls"] = []
    for c in calls:
        cd = _serialize(c, call_fields)
        cd["assistant_name"] = c.assistant.name if c.assistant else ""
        lead_data["calls"].append(cd)

    # Campaign memberships
    memberships = db.query(CampaignLead).filter(CampaignLead.lead_id == lid).all()
    lead_data["campaigns"] = []
    for cl in memberships:
        lead_data["campaigns"].append(
            {
                "campaign_id": cl.campaign_id,
                "campaign_name": cl.campaign.name if cl.campaign else "",
                "status": cl.status,
                "attempts": cl.attempts,
                "outcome": cl.outcome,
            }
        )

    return lead_data


# ===========================================================================
# CAMPAIGNS
# ===========================================================================
@app.get("/api/campaigns")
async def list_campaigns(status: Optional[str] = None, db: Session = Depends(get_db)):
    q = db.query(Campaign)
    if status:
        q = q.filter(Campaign.status == status)
    items = q.order_by(Campaign.created_at.desc()).all()
    fields = [
        "id",
        "name",
        "description",
        "status",
        "campaign_type",
        "assistant_id",
        "phone_number_id",
        "call_window_start",
        "call_window_end",
        "timezone",
        "max_concurrent_calls",
        "max_calls_per_day",
        "retry_attempts",
        "total_leads",
        "calls_made",
        "calls_answered",
        "calls_converted",
        "calls_failed",
        "avg_duration",
        "created_at",
    ]
    return {"campaigns": [_serialize(c, fields) for c in items]}


@app.post("/api/campaigns")
async def create_campaign(p: CampaignCreate, db: Session = Depends(get_db)):
    c = Campaign(**p.model_dump())
    db.add(c)
    db.commit()
    db.refresh(c)
    _log("INFO", f"Campaign created: {c.name}")
    return {"id": c.id}


@app.put("/api/campaigns/{cid}")
async def update_campaign(cid: int, p: CampaignUpdate, db: Session = Depends(get_db)):
    c = db.query(Campaign).filter(Campaign.id == cid).first()
    if not c:
        return {"error": "Not found"}
    for k, v in p.model_dump(exclude_none=True).items():
        setattr(c, k, v)
    db.commit()
    return {"id": c.id, "status": "updated"}


@app.delete("/api/campaigns/{cid}")
async def delete_campaign(cid: int, db: Session = Depends(get_db)):
    c = db.query(Campaign).filter(Campaign.id == cid).first()
    if not c:
        return {"error": "Not found"}
    db.delete(c)
    db.commit()
    return {"status": "deleted"}


@app.post("/api/campaigns/{cid}/leads")
async def assign_leads(cid: int, p: CampaignLeadAssign, db: Session = Depends(get_db)):
    c = db.query(Campaign).filter(Campaign.id == cid).first()
    if not c:
        return {"error": "Not found"}
    count = 0
    for lid in p.lead_ids:
        exists = (
            db.query(CampaignLead)
            .filter(CampaignLead.campaign_id == cid, CampaignLead.lead_id == lid)
            .first()
        )
        if not exists:
            db.add(CampaignLead(campaign_id=cid, lead_id=lid))
            count += 1
    c.total_leads = db.query(CampaignLead).filter(CampaignLead.campaign_id == cid).count()
    db.commit()
    return {"assigned": count}


@app.post("/api/campaigns/{cid}/start")
async def start_campaign(cid: int, db: Session = Depends(get_db)):
    """Load campaign leads into Redis queue and activate."""
    c = db.query(Campaign).filter(Campaign.id == cid).first()
    if not c:
        return {"error": "Not found"}
    if not redis_client:
        return {"error": "Redis not available"}
    leads = (
        db.query(CampaignLead)
        .filter(CampaignLead.campaign_id == cid, CampaignLead.status == "pending")
        .all()
    )
    if not leads:
        return {"error": "No pending leads in campaign"}
    lead_ids = [cl.lead_id for cl in leads]
    from campaign_queue import enqueue_campaign

    enqueue_campaign(redis_client, campaign_id=cid, lead_ids=lead_ids)
    c.status = "active"
    db.commit()
    _log("INFO", f"Campaign {c.name} started with {len(lead_ids)} leads")
    return {"status": "started", "leads_queued": len(lead_ids)}


@app.post("/api/campaigns/{cid}/pause")
async def pause_campaign(cid: int, db: Session = Depends(get_db)):
    c = db.query(Campaign).filter(Campaign.id == cid).first()
    if not c:
        return {"error": "Not found"}
    c.status = "paused"
    if redis_client:
        from campaign_queue import set_campaign_state

        set_campaign_state(redis_client, cid, "paused")
    db.commit()
    _log("INFO", f"Campaign {c.name} paused")
    return {"status": "paused"}


@app.post("/api/campaigns/{cid}/resume")
async def resume_campaign(cid: int, db: Session = Depends(get_db)):
    c = db.query(Campaign).filter(Campaign.id == cid).first()
    if not c:
        return {"error": "Not found"}
    c.status = "active"
    if redis_client:
        from campaign_queue import set_campaign_state

        set_campaign_state(redis_client, cid, "active")
    db.commit()
    _log("INFO", f"Campaign {c.name} resumed")
    return {"status": "active"}


@app.post("/api/campaigns/{cid}/stop")
async def stop_campaign(cid: int, db: Session = Depends(get_db)):
    c = db.query(Campaign).filter(Campaign.id == cid).first()
    if not c:
        return {"error": "Not found"}
    c.status = "completed"
    if redis_client:
        from campaign_queue import drain_campaign

        drain_campaign(redis_client, cid)
    db.commit()
    _log("INFO", f"Campaign {c.name} stopped")
    return {"status": "completed"}


@app.get("/api/campaigns/{cid}/progress")
async def campaign_progress(cid: int):
    if not redis_client:
        return {"error": "Redis not available"}
    from campaign_queue import get_campaign_progress

    return get_campaign_progress(redis_client, cid)


# ===========================================================================
# KNOWLEDGE BASE
# ===========================================================================
@app.get("/api/knowledge-bases")
async def list_kb(db: Session = Depends(get_db)):
    items = db.query(KnowledgeBase).order_by(KnowledgeBase.created_at.desc()).all()
    fields = [
        "id",
        "name",
        "description",
        "kb_type",
        "status",
        "content",
        "file_name",
        "file_size",
        "url",
        "chunk_count",
        "created_at",
    ]
    return {"knowledge_bases": [_serialize(k, fields) for k in items]}


@app.post("/api/knowledge-bases")
async def create_kb(p: KBCreate, db: Session = Depends(get_db)):
    kb = KnowledgeBase(**p.model_dump())
    if kb.content:
        kb.chunk_count = max(1, len(kb.content) // 500)
    db.add(kb)
    db.commit()
    db.refresh(kb)
    _log("INFO", f"Knowledge base created: {kb.name}")
    return {"id": kb.id}


@app.delete("/api/knowledge-bases/{kid}")
async def delete_kb(kid: int, db: Session = Depends(get_db)):
    kb = db.query(KnowledgeBase).filter(KnowledgeBase.id == kid).first()
    if not kb:
        return {"error": "Not found"}
    db.delete(kb)
    db.commit()
    return {"status": "deleted"}


# ===========================================================================
# WEBHOOKS
# ===========================================================================
@app.get("/api/webhooks")
async def list_webhooks(db: Session = Depends(get_db)):
    items = db.query(Webhook).order_by(Webhook.created_at.desc()).all()
    fields = [
        "id",
        "name",
        "url",
        "events",
        "status",
        "last_triggered",
        "total_triggers",
        "last_status_code",
        "created_at",
    ]
    return {"webhooks": [_serialize(w, fields) for w in items]}


@app.post("/api/webhooks")
async def create_webhook(p: WebhookCreate, db: Session = Depends(get_db)):
    w = Webhook(**p.model_dump(), secret=secrets.token_hex(16))
    db.add(w)
    db.commit()
    db.refresh(w)
    return {"id": w.id, "secret": w.secret}


@app.delete("/api/webhooks/{wid}")
async def delete_webhook(wid: int, db: Session = Depends(get_db)):
    w = db.query(Webhook).filter(Webhook.id == wid).first()
    if not w:
        return {"error": "Not found"}
    db.delete(w)
    db.commit()
    return {"status": "deleted"}


# ===========================================================================
# PLATFORM API KEYS
# ===========================================================================
@app.get("/api/platform-keys")
async def list_platform_keys(db: Session = Depends(get_db)):
    items = db.query(ApiKey).order_by(ApiKey.created_at.desc()).all()
    fields = [
        "id",
        "name",
        "key_prefix",
        "permissions",
        "status",
        "last_used",
        "total_requests",
        "created_at",
    ]
    return {"keys": [_serialize(k, fields) for k in items]}


@app.post("/api/platform-keys")
async def create_platform_key(
    name: str = "Default", permissions: str = "all", db: Session = Depends(get_db)
):
    raw_key = f"vrq_{secrets.token_hex(24)}"
    k = ApiKey(
        name=name,
        key_prefix=raw_key[:12],
        key_hash=hashlib.sha256(raw_key.encode()).hexdigest(),
        permissions=permissions,
    )
    db.add(k)
    db.commit()
    db.refresh(k)
    return {"id": k.id, "key": raw_key}


@app.delete("/api/platform-keys/{kid}")
async def revoke_platform_key(kid: int, db: Session = Depends(get_db)):
    k = db.query(ApiKey).filter(ApiKey.id == kid).first()
    if not k:
        return {"error": "Not found"}
    k.status = "revoked"
    db.commit()
    return {"status": "revoked"}


# ===========================================================================
# PROVIDER KEYS (OpenAI, Deepgram, etc.)
# ===========================================================================
@app.post("/api/provider-keys")
async def save_provider_keys(p: ApiKeysPayload):
    updated = []
    if p.deepgram_api_key:
        os.environ["DEEPGRAM_API_KEY"] = p.deepgram_api_key
        updated.append("DEEPGRAM")
    if p.openai_api_key:
        os.environ["OPENAI_API_KEY"] = p.openai_api_key
        updated.append("OPENAI")
    if p.cartesia_api_key:
        os.environ["CARTESIA_API_KEY"] = p.cartesia_api_key
        updated.append("CARTESIA")
    if p.twilio_account_sid:
        os.environ["TWILIO_ACCOUNT_SID"] = p.twilio_account_sid
        updated.append("TWILIO_SID")
    if p.twilio_auth_token:
        os.environ["TWILIO_AUTH_TOKEN"] = p.twilio_auth_token
        updated.append("TWILIO_TOKEN")
    _log("INFO", f"Provider keys updated: {', '.join(updated)}")
    return {"updated": updated}


@app.post("/api/config")
async def save_config(p: AgentConfigPayload):
    if p.system_prompt is not None:
        agent_config.system_prompt = p.system_prompt
    if p.voice_id is not None:
        agent_config.voice_id = p.voice_id
    if p.llm_model is not None:
        agent_config.llm_model = p.llm_model
    if p.greeting is not None:
        agent_config.greeting = p.greeting
    return {"config": agent_config.to_dict()}


# ===========================================================================
# AGENT CONTROL
# ===========================================================================
@app.post("/api/agent/start")
async def start_agent():
    agent_status["running"] = True
    agent_status["started_at"] = datetime.utcnow().isoformat()
    _log("INFO", "Agent started")
    return {"status": "running"}


@app.post("/api/agent/stop")
async def stop_agent():
    agent_status["running"] = False
    agent_status["current_call"] = None
    _log("INFO", "Agent stopped")
    return {"status": "stopped"}


@app.post("/api/twilio/setup")
async def setup_twilio(p: TwilioSetupPayload):
    global twilio_proxy
    twilio_proxy = p.proxy_host.replace("https://", "").replace("http://", "").rstrip("/")
    _log("INFO", f"Twilio proxy: {twilio_proxy}")
    return {
        "proxy": twilio_proxy,
        "webhook_url": f"https://{twilio_proxy}/twilio-webhook",
        "ws_url": f"wss://{twilio_proxy}/ws",
    }


@app.get("/api/logs")
async def get_logs():
    return {"logs": list(log_buffer)}


# ===========================================================================
# TWILIO WEBHOOK + WS
# ===========================================================================
@app.api_route("/twilio-webhook", methods=["GET", "POST"])
async def twilio_webhook(request: Request):
    host = twilio_proxy or request.headers.get("host", "localhost:7860")
    twiml = f'<?xml version="1.0" encoding="UTF-8"?><Response><Connect><Stream url="wss://{host}/ws"></Stream></Connect><Pause length="40"/></Response>'
    _log("INFO", f"Twilio webhook -> wss://{host}/ws")
    return HTMLResponse(content=twiml, media_type="application/xml")


@app.websocket("/ws")
async def twilio_ws(websocket: WebSocket):
    await websocket.accept()
    _log("INFO", "Twilio WS connected")
    if not agent_status["running"]:
        await websocket.close()
        return
    stream_sid = call_sid = None
    try:
        for _ in range(2):
            raw = await asyncio.wait_for(websocket.receive_text(), timeout=10)
            msg = json.loads(raw)
            if msg.get("event") == "start":
                start = msg.get("start", {})
                stream_sid = start.get("streamSid")
                call_sid = start.get("callSid")
                break
    except Exception as e:
        _log("ERROR", f"Handshake failed: {e}")
        await websocket.close()
        return
    if not stream_sid:
        await websocket.close()
        return

    agent_status["current_call"] = call_sid
    agent_status["calls_handled"] += 1

    db = next(get_db())
    call_record = CallLog(call_id=call_sid or "", direction="inbound", status="in-progress")
    db.add(call_record)
    db.commit()
    db.refresh(call_record)

    try:
        await run_twilio_bot(websocket, stream_sid, call_sid)
        call_record.status = "completed"
        call_record.ended_at = datetime.utcnow()
        if call_record.started_at:
            call_record.duration_seconds = (
                call_record.ended_at - call_record.started_at
            ).total_seconds()
    except Exception as e:
        _log("ERROR", f"Bot error: {e}")
        call_record.status = "failed"
        call_record.error_message = str(e)
        call_record.ended_at = datetime.utcnow()
    finally:
        db.commit()
        db.close()
        agent_status["current_call"] = None


# ===========================================================================
# RUN
# ===========================================================================
if __name__ == "__main__":
    print("\n" + "=" * 50)
    print("  VoiceRQ Platform")
    print("=" * 50 + "\n")
    uvicorn.run(
        "app:app",
        host="0.0.0.0",
        port=int(os.getenv("PORT", "7860")),
        reload=False,
        log_level="info",
    )
