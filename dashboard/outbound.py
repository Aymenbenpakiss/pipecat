"""Outbound calling module — Twilio REST API + Pipecat pipeline."""

import asyncio
import json
import os
from datetime import datetime
from typing import Optional

from agent import CallParams, active_tasks, run_twilio_bot
from fastapi import APIRouter, Depends, HTTPException, Query, Request, WebSocket
from fastapi.responses import HTMLResponse
from loguru import logger
from models import Assistant, CallLog, Campaign, CampaignLead, Lead, PhoneNumber, get_db
from prompt_builder import build_outbound_prompt
from pydantic import BaseModel
from sqlalchemy.orm import Session

router = APIRouter()

# Pending outbound call metadata keyed by call_sid
_pending_calls: dict[str, dict] = {}


# ---------------------------------------------------------------------------
# Twilio client helper
# ---------------------------------------------------------------------------
def _get_twilio_client():
    """Create a Twilio REST client from environment variables."""
    from twilio.rest import Client

    account_sid = os.getenv("TWILIO_ACCOUNT_SID", "")
    auth_token = os.getenv("TWILIO_AUTH_TOKEN", "")
    if not account_sid or not auth_token:
        raise RuntimeError("TWILIO_ACCOUNT_SID and TWILIO_AUTH_TOKEN must be set")
    return Client(account_sid, auth_token)


# ---------------------------------------------------------------------------
# Pydantic request model
# ---------------------------------------------------------------------------
class OutboundCallRequest(BaseModel):
    """Request body for initiating an outbound call."""

    assistant_id: int
    phone_number_id: Optional[int] = None
    from_number: Optional[str] = None
    campaign_id: Optional[int] = None


# ---------------------------------------------------------------------------
# TwiML builder
# ---------------------------------------------------------------------------
def build_outbound_twiml(host: str, call_id: str) -> str:
    """Build TwiML XML that connects to our outbound WebSocket.

    Args:
        host: Public hostname (no protocol prefix).
        call_id: Twilio Call SID or internal call identifier.

    Returns:
        TwiML XML string.
    """
    return (
        '<?xml version="1.0" encoding="UTF-8"?>'
        "<Response>"
        "<Connect>"
        f'<Stream url="wss://{host}/ws/outbound/{call_id}"></Stream>'
        "</Connect>"
        '<Pause length="40"/>'
        "</Response>"
    )


# ---------------------------------------------------------------------------
# Core helper — initiate an outbound call via Twilio REST
# ---------------------------------------------------------------------------
async def initiate_outbound_call(
    db: Session,
    lead: Lead,
    from_number: str,
    host: str,
    assistant_id: int,
    campaign_id: Optional[int] = None,
) -> dict:
    """Place an outbound call via Twilio and create a CallLog record.

    Args:
        db: Database session.
        lead: Lead ORM object to call.
        from_number: Caller ID (E.164).
        host: Public hostname for the TwiML webhook.
        assistant_id: ID of the assistant to use.
        campaign_id: Optional campaign ID.

    Returns:
        Dict with ``call_id`` (Twilio SID) and ``call_log_id``.
    """
    client = _get_twilio_client()

    twiml_url = f"https://{host}/twilio-outbound-webhook"

    call = client.calls.create(
        to=lead.phone,
        from_=from_number,
        url=twiml_url,
        status_callback=f"https://{host}/api/calls/twilio-status",
        status_callback_event=["initiated", "ringing", "answered", "completed"],
    )

    call_log = CallLog(
        call_id=call.sid,
        assistant_id=assistant_id,
        lead_id=lead.id,
        campaign_id=campaign_id,
        direction="outbound",
        from_number=from_number,
        to_number=lead.phone,
        status="queued",
    )
    db.add(call_log)
    db.commit()
    db.refresh(call_log)

    # Stash metadata so the WebSocket handler can pick it up
    _pending_calls[call.sid] = {
        "assistant_id": assistant_id,
        "lead_id": lead.id,
        "campaign_id": campaign_id,
        "from_number": from_number,
    }

    logger.info(f"Outbound call initiated: {call.sid} -> {lead.phone}")
    return {"call_id": call.sid, "call_log_id": call_log.id}


# ---------------------------------------------------------------------------
# REST endpoint — initiate a call to a lead
# ---------------------------------------------------------------------------
@router.post("/api/leads/{lead_id}/call")
async def call_lead(
    lead_id: int, body: OutboundCallRequest, request: Request, db: Session = Depends(get_db)
):
    """Initiate an outbound call to a lead."""
    from app import twilio_proxy

    lead = db.query(Lead).filter(Lead.id == lead_id).first()
    if not lead:
        raise HTTPException(status_code=404, detail="Lead not found")

    # Resolve caller ID
    from_number = body.from_number
    if not from_number and body.phone_number_id:
        pn = db.query(PhoneNumber).filter(PhoneNumber.id == body.phone_number_id).first()
        if not pn:
            raise HTTPException(status_code=404, detail="Phone number not found")
        from_number = pn.number
    if not from_number:
        raise HTTPException(status_code=400, detail="from_number or phone_number_id required")

    host = twilio_proxy or request.headers.get("host", "localhost:7860")

    result = await initiate_outbound_call(
        db=db,
        lead=lead,
        from_number=from_number,
        host=host,
        assistant_id=body.assistant_id,
        campaign_id=body.campaign_id,
    )
    return result


# ---------------------------------------------------------------------------
# TwiML webhook for outbound calls
# ---------------------------------------------------------------------------
@router.api_route("/twilio-outbound-webhook", methods=["GET", "POST"])
async def twilio_outbound_webhook(request: Request):
    """Return TwiML that connects the answered call to our WebSocket pipeline."""
    from app import twilio_proxy

    host = twilio_proxy or request.headers.get("host", "localhost:7860")

    # Twilio sends CallSid in form data
    form = await request.form()
    call_sid = form.get("CallSid", "unknown")

    twiml = build_outbound_twiml(host=host, call_id=call_sid)
    logger.info(f"Outbound TwiML webhook for {call_sid} -> wss://{host}/ws/outbound/{call_sid}")
    return HTMLResponse(content=twiml, media_type="application/xml")


# ---------------------------------------------------------------------------
# WebSocket — Pipecat pipeline for outbound calls
# ---------------------------------------------------------------------------
@router.websocket("/ws/outbound/{call_id}")
async def outbound_ws(websocket: WebSocket, call_id: str):
    """WebSocket handler for outbound call Pipecat pipeline."""
    await websocket.accept()
    logger.info(f"Outbound WS connected for call_id={call_id}")

    # Extract stream_sid from Twilio handshake
    stream_sid = None
    call_sid = call_id
    try:
        for _ in range(2):
            raw = await asyncio.wait_for(websocket.receive_text(), timeout=10)
            msg = json.loads(raw)
            if msg.get("event") == "start":
                start_data = msg.get("start", {})
                stream_sid = start_data.get("streamSid")
                call_sid = start_data.get("callSid", call_id)
                break
    except Exception as e:
        logger.error(f"Outbound WS handshake failed: {e}")
        await websocket.close()
        return

    if not stream_sid:
        logger.error("No streamSid received in outbound WS handshake")
        await websocket.close()
        return

    # Look up pending call metadata
    meta = _pending_calls.pop(call_sid, _pending_calls.pop(call_id, {}))

    db = next(get_db())
    call_log = None
    try:
        # Load assistant, lead, campaign
        assistant_id = meta.get("assistant_id")
        lead_id = meta.get("lead_id")
        campaign_id = meta.get("campaign_id")

        assistant = (
            db.query(Assistant).filter(Assistant.id == assistant_id).first()
            if assistant_id
            else None
        )
        lead = db.query(Lead).filter(Lead.id == lead_id).first() if lead_id else None
        campaign = (
            db.query(Campaign).filter(Campaign.id == campaign_id).first() if campaign_id else None
        )

        # Fetch recent calls for this lead
        recent_calls = []
        if lead:
            recent_calls = (
                db.query(CallLog)
                .filter(CallLog.lead_id == lead.id, CallLog.status == "completed")
                .order_by(CallLog.started_at.desc())
                .limit(5)
                .all()
            )

        # Build personalized prompt
        if assistant and lead:
            system_prompt = build_outbound_prompt(assistant, lead, campaign, recent_calls)
            greeting = (
                assistant.greeting
                or f"Hi {lead.first_name}, this is calling on behalf of our team."
            )
            voice_id = assistant.voice_id
            llm_model = assistant.llm_model
        elif assistant:
            system_prompt = assistant.system_prompt
            greeting = assistant.greeting or "Hello!"
            voice_id = assistant.voice_id
            llm_model = assistant.llm_model
        else:
            system_prompt = "You are a helpful AI phone assistant."
            greeting = "Hello!"
            voice_id = "71a7ad14-091c-4e8e-a314-022ece01c121"
            llm_model = "gpt-4o-mini"

        from monitor import AudioTapProcessor

        tap = AudioTapProcessor(call_id=call_sid)

        call_params = CallParams(
            system_prompt=system_prompt,
            voice_id=voice_id,
            llm_model=llm_model,
            greeting=greeting,
            tap_processor=tap,
            call_id=call_sid,
        )

        # Update call log status
        call_log = db.query(CallLog).filter(CallLog.call_id == call_sid).first()
        if call_log:
            call_log.status = "in-progress"
            call_log.answered_at = datetime.utcnow()
            db.commit()

        # Run the Pipecat pipeline
        await run_twilio_bot(websocket, stream_sid, call_sid, call_params)

        # Mark completed
        if call_log:
            call_log.status = "completed"
            call_log.ended_at = datetime.utcnow()
            if call_log.started_at:
                call_log.duration_seconds = (
                    call_log.ended_at - call_log.started_at
                ).total_seconds()
            db.commit()

        # Update campaign lead status if applicable
        if campaign_id and lead_id:
            cl = (
                db.query(CampaignLead)
                .filter(CampaignLead.campaign_id == campaign_id, CampaignLead.lead_id == lead_id)
                .first()
            )
            if cl:
                cl.status = "completed"
                cl.last_attempt = datetime.utcnow()
                cl.call_duration = call_log.duration_seconds if call_log else 0
                db.commit()

        _publish_call_result(call_sid, "completed", campaign_id)

    except Exception as e:
        logger.error(f"Outbound bot error for {call_sid}: {e}")
        if call_log:
            call_log.status = "failed"
            call_log.error_message = str(e)
            call_log.ended_at = datetime.utcnow()
            db.commit()
        _publish_call_result(call_sid, "failed", meta.get("campaign_id"))
    finally:
        db.close()


# ---------------------------------------------------------------------------
# Twilio status callback
# ---------------------------------------------------------------------------
@router.post("/api/calls/twilio-status")
async def twilio_status_callback(request: Request, db: Session = Depends(get_db)):
    """Handle Twilio call status webhooks."""
    form = await request.form()
    call_sid = form.get("CallSid", "")
    status = form.get("CallStatus", "")
    duration = form.get("CallDuration", "0")

    logger.info(f"Twilio status callback: {call_sid} -> {status}")

    call_log = db.query(CallLog).filter(CallLog.call_id == call_sid).first()
    if call_log:
        if status in ("completed", "busy", "no-answer", "failed", "canceled"):
            if call_log.status not in ("completed", "failed"):
                call_log.status = status
                call_log.ended_at = datetime.utcnow()
                try:
                    call_log.duration_seconds = float(duration)
                except (ValueError, TypeError):
                    pass
                db.commit()

    return {"status": "ok"}


# ---------------------------------------------------------------------------
# Redis publish helper for campaign worker
# ---------------------------------------------------------------------------
def _publish_call_result(call_sid: str, status: str, campaign_id: Optional[int] = None):
    """Publish call result to Redis for the campaign worker to consume."""
    try:
        import redis

        redis_url = os.getenv("REDIS_URL", os.getenv("REDIS_PUBLIC_URL", ""))
        if not redis_url:
            return
        rc = redis.from_url(redis_url, decode_responses=True)
        rc.publish(
            "call_results",
            json.dumps(
                {
                    "call_sid": call_sid,
                    "status": status,
                    "campaign_id": campaign_id,
                    "timestamp": datetime.utcnow().isoformat(),
                }
            ),
        )
    except Exception as e:
        logger.warning(f"Failed to publish call result to Redis: {e}")
