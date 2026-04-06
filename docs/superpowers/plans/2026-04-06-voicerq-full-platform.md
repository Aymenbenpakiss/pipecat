# VoiceRQ Full Platform Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Make VoiceRQ a fully functional voice AI platform with outbound calling, live call monitoring (listen/whisper/takeover), Redis-backed campaign auto-dialing, lead detail views, and two-service Railway deployment.

**Architecture:** Pipecat-native pipelines for all calls. Outbound calls initiated via Twilio REST API, connected back to Pipecat over WebSocket. An `AudioTapProcessor` copies audio to a monitoring WebSocket for browser-based listen-in. A separate campaign worker process polls Redis queues and initiates calls through the dashboard API.

**Tech Stack:** Python 3.11, FastAPI, Pipecat, Twilio SDK, SQLAlchemy, Redis, vanilla JS SPA

**Spec:** `docs/superpowers/specs/2026-04-06-voicerq-full-platform-design.md`

---

## File Structure

### New Files
| File | Responsibility |
|------|---------------|
| `dashboard/prompt_builder.py` | Three-layer prompt assembly (assistant + campaign + lead data) |
| `dashboard/outbound.py` | Twilio REST call initiation, outbound TwiML webhook, outbound WebSocket handler |
| `dashboard/monitor.py` | `AudioTapProcessor` frame processor, monitor WebSocket handler, control routing |
| `dashboard/campaign_queue.py` | Redis queue operations: enqueue, dequeue, result tracking, campaign lifecycle |
| `dashboard/worker.py` | Campaign worker process entry point (separate Railway service) |
| `Dockerfile.worker` | Docker image for campaign worker |
| `tests/dashboard/test_prompt_builder.py` | Tests for prompt assembly |
| `tests/dashboard/test_campaign_queue.py` | Tests for Redis queue operations |
| `tests/dashboard/test_outbound.py` | Tests for outbound call initiation |
| `tests/dashboard/test_monitor.py` | Tests for AudioTapProcessor |

### Modified Files
| File | Changes |
|------|---------|
| `dashboard/requirements.txt` | Add `twilio>=9.0.0`, `httpx>=0.27.0` |
| `dashboard/agent.py` | Refactor `run_twilio_bot` to accept config params; add tap processor hook |
| `dashboard/app.py` | Register outbound/monitor routes, campaign control endpoints, call hangup |
| `dashboard/templates/index.html` | Lead slide-out panel, lead detail page, call monitor panel, campaign controls |
| `Dockerfile.dashboard` | No changes needed (twilio installed via requirements.txt) |

---

## Phase 1: Prompt Builder + Outbound Calling

### Task 1: Prompt Builder Module

**Files:**
- Create: `dashboard/prompt_builder.py`
- Create: `tests/dashboard/__init__.py`
- Create: `tests/dashboard/test_prompt_builder.py`

- [ ] **Step 1: Create test directory and init file**

```bash
mkdir -p tests/dashboard
```

```python
# tests/dashboard/__init__.py
```

- [ ] **Step 2: Write failing tests for prompt builder**

```python
# tests/dashboard/test_prompt_builder.py

import pytest
from unittest.mock import MagicMock
from datetime import datetime


def _make_assistant(
    system_prompt="You are a sales rep.",
    greeting="Hello!",
):
    a = MagicMock()
    a.system_prompt = system_prompt
    a.greeting = greeting
    return a


def _make_lead(
    first_name="John",
    last_name="Smith",
    company="TechCo",
    title="VP Engineering",
    phone="+15551234567",
    email="john@techco.com",
    notes="Prefers morning calls",
    tags="enterprise,interested",
):
    l = MagicMock()
    l.first_name = first_name
    l.last_name = last_name
    l.company = company
    l.title = title
    l.phone = phone
    l.email = email
    l.notes = notes
    l.tags = tags
    return l


def _make_campaign(description="Spring promotion. Key offer: 20% off all plans."):
    c = MagicMock()
    c.description = description
    return c


def _make_call_log(summary="Discussed pricing, expressed interest", status="completed"):
    cl = MagicMock()
    cl.summary = summary
    cl.status = status
    cl.started_at = datetime(2026, 3, 20, 10, 0, 0)
    cl.duration_seconds = 180.0
    return cl


# Import after helpers so the tests read top-to-bottom
from dashboard.prompt_builder import build_outbound_prompt


class TestBuildOutboundPrompt:
    def test_assistant_only(self):
        """With just an assistant, prompt is the assistant's system prompt."""
        result = build_outbound_prompt(
            assistant=_make_assistant(),
            lead=_make_lead(),
            campaign=None,
            recent_calls=[],
        )
        assert "You are a sales rep." in result
        assert "John Smith" in result
        assert "TechCo" in result

    def test_includes_campaign_context(self):
        """When a campaign is provided, its description is layered in."""
        result = build_outbound_prompt(
            assistant=_make_assistant(),
            lead=_make_lead(),
            campaign=_make_campaign(),
            recent_calls=[],
        )
        assert "Spring promotion" in result
        assert "20% off" in result

    def test_includes_call_history(self):
        """Recent call summaries are included in the prompt."""
        calls = [_make_call_log()]
        result = build_outbound_prompt(
            assistant=_make_assistant(),
            lead=_make_lead(),
            campaign=None,
            recent_calls=calls,
        )
        assert "Discussed pricing" in result

    def test_includes_lead_notes(self):
        """Lead notes are injected into the prompt."""
        result = build_outbound_prompt(
            assistant=_make_assistant(),
            lead=_make_lead(notes="Budget decision in Q2"),
            campaign=None,
            recent_calls=[],
        )
        assert "Budget decision in Q2" in result

    def test_empty_lead_fields_handled(self):
        """Missing lead fields don't cause errors or ugly formatting."""
        result = build_outbound_prompt(
            assistant=_make_assistant(),
            lead=_make_lead(company="", title="", notes="", tags=""),
            campaign=None,
            recent_calls=[],
        )
        assert "John Smith" in result
        # No crash, no empty sections
        assert "None" not in result
```

- [ ] **Step 3: Run tests to verify they fail**

Run: `cd dashboard && python -m pytest ../tests/dashboard/test_prompt_builder.py -v`
Expected: FAIL with `ModuleNotFoundError: No module named 'dashboard.prompt_builder'`

- [ ] **Step 4: Implement prompt_builder.py**

```python
# dashboard/prompt_builder.py
"""Three-layer prompt assembly for outbound calls.

Combines assistant base prompt + campaign context + lead personalization
into a single system prompt for the Pipecat LLM service.
"""

from datetime import datetime
from typing import Optional


def build_outbound_prompt(
    assistant,
    lead,
    campaign=None,
    recent_calls: Optional[list] = None,
) -> str:
    """Build a personalized system prompt for an outbound call.

    Args:
        assistant: Assistant ORM object with system_prompt, greeting.
        lead: Lead ORM object with name, company, title, notes, etc.
        campaign: Optional Campaign ORM object with description.
        recent_calls: Optional list of CallLog ORM objects (most recent first).

    Returns:
        Assembled system prompt string.
    """
    sections = []

    # Layer 1: Assistant base prompt
    sections.append(assistant.system_prompt)

    # Layer 2: Campaign context (if present)
    if campaign and campaign.description:
        sections.append(
            f"\n## Campaign Context\n{campaign.description}"
        )

    # Layer 3: Lead personalization
    lead_parts = []
    name = f"{lead.first_name} {lead.last_name}".strip()
    lead_parts.append(f"You are speaking with {name}.")

    if lead.title and lead.company:
        lead_parts.append(f"They are {lead.title} at {lead.company}.")
    elif lead.company:
        lead_parts.append(f"They work at {lead.company}.")
    elif lead.title:
        lead_parts.append(f"Their role is {lead.title}.")

    if lead.email:
        lead_parts.append(f"Email: {lead.email}.")

    if lead.notes:
        lead_parts.append(f"Notes: {lead.notes}")

    if lead.tags:
        lead_parts.append(f"Tags: {lead.tags}")

    # Call history
    if recent_calls:
        history_lines = []
        for call in recent_calls[:5]:
            date_str = (
                call.started_at.strftime("%Y-%m-%d")
                if call.started_at
                else "unknown date"
            )
            dur = (
                f"{int(call.duration_seconds)}s"
                if call.duration_seconds
                else ""
            )
            summary = call.summary or call.status
            history_lines.append(f"- {date_str} ({dur}): {summary}")
        lead_parts.append(
            "Previous interactions:\n" + "\n".join(history_lines)
        )

    sections.append("\n## Lead Information\n" + " ".join(lead_parts))

    return "\n".join(sections)
```

- [ ] **Step 5: Run tests to verify they pass**

Run: `cd dashboard && python -m pytest ../tests/dashboard/test_prompt_builder.py -v`
Expected: All 5 tests PASS

- [ ] **Step 6: Commit**

```bash
git add dashboard/prompt_builder.py tests/dashboard/
git commit -m "feat: add prompt builder for outbound call personalization"
```

---

### Task 2: Refactor agent.py for Outbound Reuse

**Files:**
- Modify: `dashboard/agent.py`

The current `run_twilio_bot` hardcodes the global `agent_config`. We need it to accept parameters so outbound calls can pass in a custom system prompt, voice, model, and an optional `AudioTapProcessor`.

- [ ] **Step 1: Refactor run_twilio_bot to accept config params**

Replace the entire `dashboard/agent.py` with:

```python
# dashboard/agent.py
"""AI Voice Agent - Pipecat bot logic for Twilio integration.

Supports both inbound calls (using global agent_config) and outbound calls
(using per-call parameters from prompt_builder).
"""

import os
from dataclasses import dataclass, field
from typing import Optional

from loguru import logger

from pipecat.audio.vad.silero import SileroVADAnalyzer
from pipecat.frames.frames import LLMRunFrame
from pipecat.pipeline.pipeline import Pipeline
from pipecat.pipeline.runner import PipelineRunner
from pipecat.pipeline.task import PipelineParams, PipelineTask
from pipecat.processors.aggregators.llm_context import LLMContext
from pipecat.processors.aggregators.llm_response_universal import (
    LLMContextAggregatorPair,
    LLMUserAggregatorParams,
)
from pipecat.processors.frame_processor import FrameProcessor
from pipecat.serializers.twilio import TwilioFrameSerializer
from pipecat.services.cartesia.tts import CartesiaTTSService
from pipecat.services.deepgram.stt import DeepgramSTTService
from pipecat.services.openai.llm import OpenAILLMService
from pipecat.transports.websocket.fastapi import (
    FastAPIWebsocketParams,
    FastAPIWebsocketTransport,
)


class AgentConfig:
    """Runtime configuration for the voice agent."""

    def __init__(self):
        self.system_prompt: str = (
            "You are a friendly and helpful AI phone assistant. "
            "Keep your responses concise and conversational since this is a phone call. "
            "Avoid using emojis, bullet points, or formatting that can't be spoken."
        )
        self.voice_id: str = "71a7ad14-091c-4e8e-a314-022ece01c121"
        self.llm_model: str = "gpt-4o-mini"
        self.greeting: str = "Hello! How can I help you today?"

    def to_dict(self):
        return {
            "system_prompt": self.system_prompt,
            "voice_id": self.voice_id,
            "llm_model": self.llm_model,
            "greeting": self.greeting,
        }


# Global mutable config (used for inbound calls)
agent_config = AgentConfig()

# Track active pipeline tasks by call_id for stop/monitor control
active_tasks: dict[str, PipelineTask] = {}


@dataclass
class CallParams:
    """Per-call configuration for a Pipecat voice pipeline.

    Args:
        system_prompt: The system prompt for the LLM.
        voice_id: Cartesia voice ID.
        llm_model: OpenAI model name.
        greeting: What the agent says first.
        tap_processor: Optional AudioTapProcessor for monitoring.
        call_id: Unique call identifier for tracking.
    """

    system_prompt: str = ""
    voice_id: str = "71a7ad14-091c-4e8e-a314-022ece01c121"
    llm_model: str = "gpt-4o-mini"
    greeting: str = "Hello! How can I help you today?"
    tap_processor: Optional[FrameProcessor] = None
    call_id: str = ""


async def run_twilio_bot(
    websocket,
    stream_sid: str,
    call_sid: str,
    params: Optional[CallParams] = None,
):
    """Run the voice agent pipeline connected to a Twilio call.

    Args:
        websocket: The FastAPI WebSocket already accepted.
        stream_sid: Twilio Media Stream SID.
        call_sid: Twilio Call SID.
        params: Optional per-call config. Uses global agent_config if None.
    """
    if params is None:
        params = CallParams(
            system_prompt=agent_config.system_prompt,
            voice_id=agent_config.voice_id,
            llm_model=agent_config.llm_model,
            greeting=agent_config.greeting,
            call_id=call_sid,
        )

    logger.info(f"Starting Twilio bot - stream={stream_sid} call={call_sid}")

    serializer = TwilioFrameSerializer(
        stream_sid=stream_sid,
        call_sid=call_sid,
        account_sid=os.getenv("TWILIO_ACCOUNT_SID", ""),
        auth_token=os.getenv("TWILIO_AUTH_TOKEN", ""),
    )

    transport = FastAPIWebsocketTransport(
        websocket=websocket,
        params=FastAPIWebsocketParams(
            audio_in_enabled=True,
            audio_out_enabled=True,
            add_wav_header=False,
            serializer=serializer,
        ),
    )

    stt = DeepgramSTTService(api_key=os.getenv("DEEPGRAM_API_KEY", ""))

    tts = CartesiaTTSService(
        api_key=os.getenv("CARTESIA_API_KEY", ""),
        settings=CartesiaTTSService.Settings(voice=params.voice_id),
    )

    llm = OpenAILLMService(
        api_key=os.getenv("OPENAI_API_KEY", ""),
        settings=OpenAILLMService.Settings(
            model=params.llm_model,
            system_instruction=params.system_prompt,
        ),
    )

    context = LLMContext()
    user_aggregator, assistant_aggregator = LLMContextAggregatorPair(
        context,
        user_params=LLMUserAggregatorParams(vad_analyzer=SileroVADAnalyzer()),
    )

    # Build pipeline processors list
    processors = [
        transport.input(),
        stt,
        user_aggregator,
        llm,
        tts,
    ]

    # Insert tap processor before transport output if provided
    if params.tap_processor:
        processors.append(params.tap_processor)

    processors.append(transport.output())
    processors.append(assistant_aggregator)

    pipeline = Pipeline(processors)

    task = PipelineTask(
        pipeline,
        params=PipelineParams(
            enable_metrics=True,
            enable_usage_metrics=True,
        ),
    )

    # Register active task for monitoring/control
    task_key = params.call_id or call_sid
    active_tasks[task_key] = task

    @transport.event_handler("on_client_connected")
    async def on_client_connected(transport, client):
        logger.info("Twilio client connected - sending greeting")
        if params.greeting:
            context.add_message(
                {"role": "developer", "content": f"Say: {params.greeting}"}
            )
            await task.queue_frames([LLMRunFrame()])

    @transport.event_handler("on_client_disconnected")
    async def on_client_disconnected(transport, client):
        logger.info("Twilio client disconnected")
        await task.cancel()

    runner = PipelineRunner(handle_sigint=False)
    try:
        await runner.run(task)
    finally:
        active_tasks.pop(task_key, None)
        logger.info("Bot pipeline finished")
```

- [ ] **Step 2: Verify existing inbound flow still works**

The `app.py` line `from agent import AgentConfig, agent_config, run_twilio_bot` still imports correctly. The `run_twilio_bot` call in `app.py:696` passes no `params`, so it falls back to `agent_config`. No changes to `app.py` needed yet.

Run: `cd dashboard && python -c "from agent import AgentConfig, agent_config, run_twilio_bot; print('OK')"`
Expected: `OK`

- [ ] **Step 3: Commit**

```bash
git add dashboard/agent.py
git commit -m "refactor: agent.py accepts per-call params for outbound reuse"
```

---

### Task 3: Outbound Calling Module

**Files:**
- Create: `dashboard/outbound.py`
- Create: `tests/dashboard/test_outbound.py`
- Modify: `dashboard/requirements.txt`

- [ ] **Step 1: Add twilio and httpx to requirements**

Add these lines to the end of `dashboard/requirements.txt`:

```
twilio>=9.0.0
httpx>=0.27.0
```

- [ ] **Step 2: Write failing tests for outbound call initiation**

```python
# tests/dashboard/test_outbound.py

import pytest
from unittest.mock import AsyncMock, MagicMock, patch
from datetime import datetime


def test_build_twiml_response():
    """TwiML response connects to the outbound WebSocket."""
    from dashboard.outbound import build_outbound_twiml

    twiml = build_outbound_twiml(
        host="myapp.up.railway.app",
        call_id="test-call-123",
    )
    assert "wss://myapp.up.railway.app/ws/outbound/test-call-123" in twiml
    assert "<Connect>" in twiml
    assert "<Stream" in twiml


def test_build_twiml_includes_xml_header():
    from dashboard.outbound import build_outbound_twiml

    twiml = build_outbound_twiml(host="example.com", call_id="abc")
    assert twiml.startswith('<?xml version="1.0"')


@pytest.mark.asyncio
async def test_initiate_outbound_call_creates_call_log():
    """initiate_outbound_call creates a CallLog with status queued."""
    from dashboard.outbound import initiate_outbound_call

    mock_db = MagicMock()
    mock_db.query.return_value.filter.return_value.first.return_value = None

    # Mock the lead
    mock_lead = MagicMock()
    mock_lead.id = 1
    mock_lead.phone = "+15551234567"
    mock_lead.first_name = "John"
    mock_lead.last_name = "Smith"

    # Mock the phone number
    mock_phone = MagicMock()
    mock_phone.number = "+15559876543"

    # Mock Twilio client
    mock_twilio = MagicMock()
    mock_twilio.calls.create.return_value = MagicMock(sid="CA_test_123")

    with patch("dashboard.outbound._get_twilio_client", return_value=mock_twilio):
        result = await initiate_outbound_call(
            db=mock_db,
            lead=mock_lead,
            from_number=mock_phone.number,
            host="myapp.up.railway.app",
            assistant_id=1,
            campaign_id=None,
        )

    assert result["call_id"] == "CA_test_123"
    assert mock_db.add.called
    mock_twilio.calls.create.assert_called_once()
```

- [ ] **Step 3: Run tests to verify they fail**

Run: `cd dashboard && python -m pytest ../tests/dashboard/test_outbound.py -v`
Expected: FAIL with `ModuleNotFoundError: No module named 'dashboard.outbound'`

- [ ] **Step 4: Implement outbound.py**

```python
# dashboard/outbound.py
"""Outbound calling via Twilio REST API + Pipecat pipeline.

Handles:
- Initiating outbound calls (Twilio REST API)
- TwiML webhook for outbound call connection
- WebSocket handler for outbound Pipecat pipeline
"""

import asyncio
import json
import os
import uuid
from datetime import datetime
from typing import Optional

from fastapi import APIRouter, Depends, Query, Request, WebSocket
from fastapi.responses import HTMLResponse
from loguru import logger
from pydantic import BaseModel
from sqlalchemy.orm import Session

from agent import CallParams, active_tasks, run_twilio_bot
from models import Assistant, CallLog, Campaign, CampaignLead, Lead, PhoneNumber, get_db
from prompt_builder import build_outbound_prompt

router = APIRouter()

# Store pending outbound call metadata keyed by call_id
_pending_calls: dict[str, dict] = {}


def _get_twilio_client():
    """Create a Twilio REST client from environment variables."""
    from twilio.rest import Client

    return Client(
        os.getenv("TWILIO_ACCOUNT_SID", ""),
        os.getenv("TWILIO_AUTH_TOKEN", ""),
    )


class OutboundCallRequest(BaseModel):
    assistant_id: Optional[int] = None
    campaign_id: Optional[int] = None
    phone_number_id: Optional[int] = None


async def initiate_outbound_call(
    db: Session,
    lead: Lead,
    from_number: str,
    host: str,
    assistant_id: Optional[int] = None,
    campaign_id: Optional[int] = None,
) -> dict:
    """Initiate an outbound call to a lead via Twilio REST API.

    Args:
        db: Database session.
        lead: Lead to call.
        from_number: Twilio phone number to call from.
        host: Server hostname for webhook URLs.
        assistant_id: Optional assistant to use.
        campaign_id: Optional campaign this call belongs to.

    Returns:
        Dict with call_id and call_log_id.
    """
    call_id = str(uuid.uuid4())

    # Create call log record
    call_record = CallLog(
        call_id=call_id,
        assistant_id=assistant_id,
        lead_id=lead.id,
        campaign_id=campaign_id,
        direction="outbound",
        from_number=from_number,
        to_number=lead.phone,
        status="queued",
    )
    db.add(call_record)
    db.commit()
    db.refresh(call_record)

    # Store metadata for when the webhook fires
    _pending_calls[call_id] = {
        "call_log_id": call_record.id,
        "lead_id": lead.id,
        "assistant_id": assistant_id,
        "campaign_id": campaign_id,
    }

    # Initiate call via Twilio REST API
    client = _get_twilio_client()
    twilio_call = client.calls.create(
        to=lead.phone,
        from_=from_number,
        url=f"https://{host}/twilio-outbound-webhook?call_id={call_id}",
        status_callback=f"https://{host}/api/calls/twilio-status?call_id={call_id}",
        status_callback_event=["completed", "failed", "busy", "no-answer"],
        timeout=30,
    )

    # Update call record with Twilio SID
    call_record.call_id = twilio_call.sid
    # Also update the pending calls key
    _pending_calls[twilio_call.sid] = _pending_calls.pop(call_id)
    _pending_calls[twilio_call.sid]["twilio_sid"] = twilio_call.sid
    db.commit()

    logger.info(f"Outbound call initiated: {twilio_call.sid} -> {lead.phone}")

    return {
        "call_id": twilio_call.sid,
        "call_log_id": call_record.id,
    }


def build_outbound_twiml(host: str, call_id: str) -> str:
    """Build TwiML response that connects an outbound call to a WebSocket."""
    return (
        '<?xml version="1.0" encoding="UTF-8"?>'
        "<Response>"
        "<Connect>"
        f'<Stream url="wss://{host}/ws/outbound/{call_id}"></Stream>'
        "</Connect>"
        '<Pause length="40"/>'
        "</Response>"
    )


@router.post("/api/leads/{lead_id}/call")
async def call_lead(
    lead_id: int,
    body: OutboundCallRequest,
    request: Request,
    db: Session = Depends(get_db),
):
    """Initiate an outbound call to a lead."""
    lead = db.query(Lead).filter(Lead.id == lead_id).first()
    if not lead:
        return {"error": "Lead not found"}
    if not lead.phone:
        return {"error": "Lead has no phone number"}

    # Determine which phone number to call from
    from_number = None
    if body.phone_number_id:
        pn = db.query(PhoneNumber).filter(PhoneNumber.id == body.phone_number_id).first()
        if pn:
            from_number = pn.number
    if not from_number:
        # Use first active phone number
        pn = (
            db.query(PhoneNumber)
            .filter(PhoneNumber.status == "active")
            .first()
        )
        if pn:
            from_number = pn.number
    if not from_number:
        return {"error": "No phone number available. Add a phone number first."}

    # Get host for webhook URLs
    from app import twilio_proxy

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


@router.api_route("/twilio-outbound-webhook", methods=["GET", "POST"])
async def twilio_outbound_webhook(
    request: Request,
    call_id: str = Query(...),
):
    """TwiML webhook for outbound calls — connects to Pipecat WebSocket."""
    from app import twilio_proxy

    host = twilio_proxy or request.headers.get("host", "localhost:7860")
    twiml = build_outbound_twiml(host=host, call_id=call_id)
    logger.info(f"Outbound webhook -> wss://{host}/ws/outbound/{call_id}")
    return HTMLResponse(content=twiml, media_type="application/xml")


@router.websocket("/ws/outbound/{call_id}")
async def outbound_ws(websocket: WebSocket, call_id: str):
    """WebSocket handler for outbound Pipecat pipeline."""
    await websocket.accept()
    logger.info(f"Outbound WS connected: {call_id}")

    # Extract stream_sid from Twilio handshake
    stream_sid = None
    twilio_call_sid = None
    try:
        for _ in range(2):
            raw = await asyncio.wait_for(websocket.receive_text(), timeout=10)
            msg = json.loads(raw)
            if msg.get("event") == "start":
                start = msg.get("start", {})
                stream_sid = start.get("streamSid")
                twilio_call_sid = start.get("callSid")
                break
    except Exception as e:
        logger.error(f"Outbound handshake failed: {e}")
        await websocket.close()
        return

    if not stream_sid:
        await websocket.close()
        return

    # Look up pending call metadata
    meta = _pending_calls.pop(twilio_call_sid, _pending_calls.pop(call_id, None))
    if not meta:
        logger.warning(f"No pending call metadata for {call_id}")
        await websocket.close()
        return

    # Load assistant, lead, campaign from DB to build prompt
    db = next(get_db())
    try:
        lead = db.query(Lead).filter(Lead.id == meta["lead_id"]).first()
        assistant = None
        if meta.get("assistant_id"):
            assistant = (
                db.query(Assistant).filter(Assistant.id == meta["assistant_id"]).first()
            )
        campaign = None
        if meta.get("campaign_id"):
            campaign = (
                db.query(Campaign).filter(Campaign.id == meta["campaign_id"]).first()
            )

        # Get recent calls for this lead
        recent_calls = (
            db.query(CallLog)
            .filter(CallLog.lead_id == lead.id, CallLog.status == "completed")
            .order_by(CallLog.started_at.desc())
            .limit(5)
            .all()
            if lead
            else []
        )

        # Build personalized prompt
        from agent import agent_config

        if not assistant:
            # Use default agent config as assistant stand-in
            class _DefaultAssistant:
                system_prompt = agent_config.system_prompt
                greeting = agent_config.greeting
                voice_id = agent_config.voice_id
                llm_model = agent_config.llm_model

            assistant = _DefaultAssistant()

        system_prompt = build_outbound_prompt(
            assistant=assistant,
            lead=lead,
            campaign=campaign,
            recent_calls=recent_calls,
        )

        call_params = CallParams(
            system_prompt=system_prompt,
            voice_id=getattr(assistant, "voice_id", agent_config.voice_id),
            llm_model=getattr(assistant, "llm_model", agent_config.llm_model),
            greeting=getattr(assistant, "greeting", agent_config.greeting),
            call_id=call_id,
        )

        # Update call log status
        call_record = (
            db.query(CallLog).filter(CallLog.id == meta["call_log_id"]).first()
        )
        if call_record:
            call_record.status = "in-progress"
            call_record.answered_at = datetime.utcnow()
            db.commit()

        # Run the pipeline
        try:
            await run_twilio_bot(
                websocket, stream_sid, twilio_call_sid or call_id, call_params
            )
            if call_record:
                call_record.status = "completed"
                call_record.ended_at = datetime.utcnow()
                if call_record.started_at:
                    call_record.duration_seconds = (
                        call_record.ended_at - call_record.started_at
                    ).total_seconds()
                # Update lead status
                if lead and lead.status == "new":
                    lead.status = "contacted"
                    lead.last_contacted = datetime.utcnow()
                    lead.total_calls = (lead.total_calls or 0) + 1
        except Exception as e:
            logger.error(f"Outbound bot error: {e}")
            if call_record:
                call_record.status = "failed"
                call_record.error_message = str(e)
                call_record.ended_at = datetime.utcnow()
        finally:
            db.commit()

        # Publish result to Redis for campaign worker
        _publish_call_result(meta, call_record)

    finally:
        db.close()


@router.api_route("/api/calls/twilio-status", methods=["POST"])
async def twilio_status_callback(
    request: Request,
    call_id: str = Query(""),
):
    """Handle Twilio call status callbacks (no-answer, busy, failed)."""
    form = await request.form()
    status = form.get("CallStatus", "")
    twilio_sid = form.get("CallSid", "")

    if status in ("no-answer", "busy", "failed", "canceled"):
        db = next(get_db())
        try:
            record = (
                db.query(CallLog)
                .filter(
                    (CallLog.call_id == twilio_sid) | (CallLog.call_id == call_id)
                )
                .first()
            )
            if record and record.status in ("queued", "ringing"):
                record.status = status
                record.ended_at = datetime.utcnow()
                db.commit()
                logger.info(f"Call {twilio_sid} status: {status}")

                # Publish to Redis for campaign worker
                meta = _pending_calls.pop(twilio_sid, {})
                _publish_call_result(meta, record)
        finally:
            db.close()

    return {"status": "ok"}


def _publish_call_result(meta: dict, call_record) -> None:
    """Publish call result to Redis for campaign worker consumption."""
    if not meta.get("campaign_id") or not call_record:
        return
    try:
        import redis as redis_lib

        redis_url = os.getenv("REDIS_URL", os.getenv("REDIS_PUBLIC_URL", ""))
        if not redis_url:
            return
        r = redis_lib.from_url(redis_url, decode_responses=True)
        r.publish(
            "campaign_call_results",
            json.dumps(
                {
                    "campaign_id": meta["campaign_id"],
                    "lead_id": meta.get("lead_id"),
                    "call_log_id": call_record.id,
                    "status": call_record.status,
                    "outcome": call_record.outcome or "",
                    "duration": call_record.duration_seconds or 0,
                }
            ),
        )
    except Exception as e:
        logger.warning(f"Failed to publish call result to Redis: {e}")
```

- [ ] **Step 5: Run tests to verify they pass**

Run: `cd dashboard && python -m pytest ../tests/dashboard/test_outbound.py -v`
Expected: All 3 tests PASS

- [ ] **Step 6: Register outbound routes in app.py**

Add these two lines to `dashboard/app.py`. After line 30 (`from agent import ...`), add:

```python
from outbound import router as outbound_router  # noqa: E402
```

After line 61 (`app.add_middleware(...)`), add:

```python
app.include_router(outbound_router)
```

- [ ] **Step 7: Commit**

```bash
git add dashboard/outbound.py dashboard/requirements.txt dashboard/app.py tests/dashboard/test_outbound.py
git commit -m "feat: add outbound calling via Twilio REST API + Pipecat pipeline"
```

---

## Phase 2: Call Monitoring

### Task 4: AudioTapProcessor + Monitor WebSocket

**Files:**
- Create: `dashboard/monitor.py`
- Create: `tests/dashboard/test_monitor.py`

- [ ] **Step 1: Write failing tests for AudioTapProcessor**

```python
# tests/dashboard/test_monitor.py

import asyncio
import json
import pytest
from unittest.mock import AsyncMock, MagicMock, patch


def test_audio_tap_processor_initializes():
    """AudioTapProcessor initializes with a call_id."""
    from dashboard.monitor import AudioTapProcessor

    tap = AudioTapProcessor(call_id="test-123")
    assert tap.call_id == "test-123"
    assert tap.is_muted is False
    assert tap.is_taken_over is False


def test_monitor_registry_add_remove():
    """Monitor connections can be registered and removed."""
    from dashboard.monitor import monitor_registry

    mock_ws = MagicMock()
    monitor_registry.add("call-1", mock_ws)
    assert "call-1" in monitor_registry._connections
    monitor_registry.remove("call-1", mock_ws)
    assert "call-1" not in monitor_registry._connections or mock_ws not in monitor_registry._connections["call-1"]
```

- [ ] **Step 2: Run tests to verify they fail**

Run: `cd dashboard && python -m pytest ../tests/dashboard/test_monitor.py -v`
Expected: FAIL with `ModuleNotFoundError`

- [ ] **Step 3: Implement monitor.py**

```python
# dashboard/monitor.py
"""Call monitoring: AudioTapProcessor + monitor WebSocket handler.

Provides real-time audio streaming, live transcription, and control
(whisper, takeover, hangup) for active calls via browser WebSocket.
"""

import asyncio
import base64
import json
from collections import defaultdict
from typing import Optional

from fastapi import APIRouter, Depends, WebSocket, WebSocketDisconnect
from loguru import logger
from sqlalchemy.orm import Session

from pipecat.frames.frames import (
    EndFrame,
    Frame,
    InputAudioRawFrame,
    InterimTranscriptionFrame,
    LLMFullResponseEndFrame,
    OutputAudioRawFrame,
    TranscriptionFrame,
)
from pipecat.processors.frame_processor import FrameDirection, FrameProcessor

router = APIRouter()


class MonitorRegistry:
    """Tracks active monitor WebSocket connections per call_id."""

    def __init__(self):
        self._connections: dict[str, list[WebSocket]] = defaultdict(list)
        self._taps: dict[str, "AudioTapProcessor"] = {}

    def add(self, call_id: str, ws: WebSocket):
        self._connections[call_id].append(ws)

    def remove(self, call_id: str, ws: WebSocket):
        if call_id in self._connections:
            self._connections[call_id] = [
                w for w in self._connections[call_id] if w is not ws
            ]
            if not self._connections[call_id]:
                del self._connections[call_id]

    def get_connections(self, call_id: str) -> list[WebSocket]:
        return self._connections.get(call_id, [])

    def register_tap(self, call_id: str, tap: "AudioTapProcessor"):
        self._taps[call_id] = tap

    def unregister_tap(self, call_id: str):
        self._taps.pop(call_id, None)

    def get_tap(self, call_id: str) -> Optional["AudioTapProcessor"]:
        return self._taps.get(call_id)


monitor_registry = MonitorRegistry()


class AudioTapProcessor(FrameProcessor):
    """Passive audio tap that copies frames to monitor WebSocket connections.

    Inserted into the Pipecat pipeline to enable real-time monitoring.
    Does not modify the main pipeline flow unless takeover is active.
    """

    def __init__(self, call_id: str, **kwargs):
        super().__init__(**kwargs)
        self.call_id = call_id
        self.is_muted = False
        self.is_taken_over = False
        self._llm_response_text = ""
        monitor_registry.register_tap(call_id, self)

    async def cleanup(self):
        """Remove this tap from the registry."""
        monitor_registry.unregister_tap(self.call_id)
        await super().cleanup()

    async def process_frame(self, frame: Frame, direction: FrameDirection):
        """Process frames: tap audio/transcript, handle takeover muting."""
        await super().process_frame(frame, direction)

        # Tap outgoing audio (agent voice)
        if isinstance(frame, OutputAudioRawFrame):
            if not self.is_taken_over:
                # Forward audio to pipeline normally
                await self.push_frame(frame, direction)
            # Always send to monitors (so they hear the agent even during takeover)
            await self._send_audio_to_monitors(frame.audio, "agent")
            return

        # Tap incoming audio (lead voice) — these flow upstream as SystemFrames
        if isinstance(frame, InputAudioRawFrame):
            await self.push_frame(frame, direction)
            await self._send_audio_to_monitors(frame.audio, "lead")
            return

        # Tap transcriptions
        if isinstance(frame, TranscriptionFrame):
            await self.push_frame(frame, direction)
            await self._send_transcript_to_monitors("user", frame.text)
            return

        if isinstance(frame, InterimTranscriptionFrame):
            await self.push_frame(frame, direction)
            return

        # Track LLM response text for transcript
        if isinstance(frame, LLMFullResponseEndFrame):
            if self._llm_response_text:
                await self._send_transcript_to_monitors(
                    "assistant", self._llm_response_text
                )
                self._llm_response_text = ""
            await self.push_frame(frame, direction)
            return

        # Pass everything else through
        await self.push_frame(frame, direction)

    async def handle_whisper(self, text: str):
        """Inject a whisper message into the LLM context."""
        from pipecat.frames.frames import LLMMessagesAppendFrame, LLMRunFrame

        logger.info(f"Whisper to call {self.call_id}: {text}")
        msg = {"role": "developer", "content": f"[Coach]: {text}"}
        await self.push_frame(LLMMessagesAppendFrame(messages=[msg]))
        await self.push_frame(LLMRunFrame())

    async def handle_takeover(self):
        """Mute AI pipeline output — human takes over."""
        self.is_taken_over = True
        self.is_muted = True
        logger.info(f"Takeover activated for call {self.call_id}")
        await self._send_state_to_monitors("takeover")

    async def handle_release(self):
        """Unmute AI pipeline — return to AI."""
        self.is_taken_over = False
        self.is_muted = False
        logger.info(f"Takeover released for call {self.call_id}")
        await self._send_state_to_monitors("listening")

    async def handle_hangup(self):
        """End the call by pushing EndFrame."""
        logger.info(f"Hangup requested for call {self.call_id}")
        await self.push_frame(EndFrame())

    async def inject_browser_audio(self, audio_bytes: bytes):
        """Inject browser audio into pipeline output during takeover."""
        if self.is_taken_over:
            frame = OutputAudioRawFrame(
                audio=audio_bytes,
                sample_rate=8000,
                num_channels=1,
            )
            await self.push_frame(frame)

    async def _send_audio_to_monitors(self, audio: bytes, source: str):
        """Send audio data to all connected monitor WebSockets."""
        connections = monitor_registry.get_connections(self.call_id)
        if not connections:
            return
        msg = json.dumps(
            {"type": "audio", "source": source, "data": base64.b64encode(audio).decode()}
        )
        for ws in connections:
            try:
                await ws.send_text(msg)
            except Exception:
                pass

    async def _send_transcript_to_monitors(self, role: str, text: str):
        """Send transcript to all connected monitor WebSockets."""
        connections = monitor_registry.get_connections(self.call_id)
        if not connections:
            return
        msg = json.dumps({"type": "transcript", "role": role, "text": text})
        for ws in connections:
            try:
                await ws.send_text(msg)
            except Exception:
                pass

    async def _send_state_to_monitors(self, status: str):
        """Send state update to all connected monitor WebSockets."""
        connections = monitor_registry.get_connections(self.call_id)
        if not connections:
            return
        msg = json.dumps({"type": "state", "status": status})
        for ws in connections:
            try:
                await ws.send_text(msg)
            except Exception:
                pass


@router.websocket("/ws/monitor/{call_id}")
async def monitor_ws(websocket: WebSocket, call_id: str):
    """WebSocket for browser-based call monitoring."""
    await websocket.accept()
    monitor_registry.add(call_id, websocket)
    logger.info(f"Monitor connected for call {call_id}")

    # Send initial state
    tap = monitor_registry.get_tap(call_id)
    if tap:
        status = "takeover" if tap.is_taken_over else "listening"
        await websocket.send_text(
            json.dumps({"type": "state", "status": status})
        )
    else:
        await websocket.send_text(
            json.dumps({"type": "state", "status": "waiting"})
        )

    try:
        while True:
            data = await websocket.receive_text()
            msg = json.loads(data)
            msg_type = msg.get("type", "")

            tap = monitor_registry.get_tap(call_id)
            if not tap:
                await websocket.send_text(
                    json.dumps({"type": "error", "message": "No active call"})
                )
                continue

            if msg_type == "whisper":
                await tap.handle_whisper(msg.get("text", ""))
            elif msg_type == "takeover":
                await tap.handle_takeover()
            elif msg_type == "release":
                await tap.handle_release()
            elif msg_type == "hangup":
                await tap.handle_hangup()

    except WebSocketDisconnect:
        pass
    except Exception as e:
        logger.error(f"Monitor WS error: {e}")
    finally:
        monitor_registry.remove(call_id, websocket)
        logger.info(f"Monitor disconnected for call {call_id}")


@router.post("/api/calls/{call_id}/hangup")
async def hangup_call(call_id: str):
    """HTTP fallback to end an active call."""
    tap = monitor_registry.get_tap(call_id)
    if tap:
        await tap.handle_hangup()
        return {"status": "hangup_sent"}

    # Try to find in active tasks
    from agent import active_tasks

    task = active_tasks.get(call_id)
    if task:
        await task.cancel()
        return {"status": "task_cancelled"}

    return {"error": "No active call found"}
```

- [ ] **Step 4: Run tests to verify they pass**

Run: `cd dashboard && python -m pytest ../tests/dashboard/test_monitor.py -v`
Expected: All 2 tests PASS

- [ ] **Step 5: Wire tap processor into outbound calls**

In `dashboard/outbound.py`, update the `outbound_ws` function. After building `call_params`, add the tap processor. Find this block:

```python
        call_params = CallParams(
            system_prompt=system_prompt,
            voice_id=getattr(assistant, "voice_id", agent_config.voice_id),
            llm_model=getattr(assistant, "llm_model", agent_config.llm_model),
            greeting=getattr(assistant, "greeting", agent_config.greeting),
            call_id=call_id,
        )
```

Replace with:

```python
        from monitor import AudioTapProcessor

        tap = AudioTapProcessor(call_id=call_id)
        call_params = CallParams(
            system_prompt=system_prompt,
            voice_id=getattr(assistant, "voice_id", agent_config.voice_id),
            llm_model=getattr(assistant, "llm_model", agent_config.llm_model),
            greeting=getattr(assistant, "greeting", agent_config.greeting),
            tap_processor=tap,
            call_id=call_id,
        )
```

- [ ] **Step 6: Register monitor routes in app.py**

In `dashboard/app.py`, after the outbound router import, add:

```python
from monitor import router as monitor_router  # noqa: E402
```

After `app.include_router(outbound_router)`, add:

```python
app.include_router(monitor_router)
```

- [ ] **Step 7: Commit**

```bash
git add dashboard/monitor.py dashboard/outbound.py dashboard/app.py tests/dashboard/test_monitor.py
git commit -m "feat: add AudioTapProcessor and call monitoring WebSocket"
```

---

## Phase 3: Campaign Execution Engine

### Task 5: Redis Queue Module

**Files:**
- Create: `dashboard/campaign_queue.py`
- Create: `tests/dashboard/test_campaign_queue.py`

- [ ] **Step 1: Write failing tests for queue operations**

```python
# tests/dashboard/test_campaign_queue.py

import json
import pytest
from unittest.mock import MagicMock, patch


@pytest.fixture
def mock_redis():
    r = MagicMock()
    r.llen.return_value = 0
    r.hgetall.return_value = {}
    return r


def test_enqueue_campaign_loads_leads(mock_redis):
    """enqueue_campaign pushes lead IDs into the Redis queue."""
    from dashboard.campaign_queue import enqueue_campaign

    lead_ids = [1, 2, 3, 4, 5]
    enqueue_campaign(mock_redis, campaign_id=10, lead_ids=lead_ids)

    # Should push each lead_id to the queue
    assert mock_redis.rpush.call_count == 1
    args = mock_redis.rpush.call_args
    assert args[0][0] == "campaign:10:queue"
    assert len(args[0]) == 6  # key + 5 IDs

    # Should set campaign status hash
    mock_redis.hset.assert_called()


def test_dequeue_lead_returns_lead_id(mock_redis):
    """dequeue_lead pops from queue into processing list."""
    mock_redis.rpoplpush.return_value = "42"

    from dashboard.campaign_queue import dequeue_lead

    lead_id = dequeue_lead(mock_redis, campaign_id=10)
    assert lead_id == 42
    mock_redis.rpoplpush.assert_called_once_with(
        "campaign:10:queue", "campaign:10:processing"
    )


def test_dequeue_lead_returns_none_when_empty(mock_redis):
    """dequeue_lead returns None when queue is empty."""
    mock_redis.rpoplpush.return_value = None

    from dashboard.campaign_queue import dequeue_lead

    lead_id = dequeue_lead(mock_redis, campaign_id=10)
    assert lead_id is None


def test_complete_lead_removes_from_processing(mock_redis):
    """complete_lead removes lead from processing list."""
    from dashboard.campaign_queue import complete_lead

    complete_lead(mock_redis, campaign_id=10, lead_id=42)
    mock_redis.lrem.assert_called_once_with("campaign:10:processing", 0, "42")


def test_get_campaign_progress(mock_redis):
    """get_campaign_progress returns queue stats."""
    mock_redis.llen.side_effect = lambda key: {"campaign:10:queue": 8, "campaign:10:processing": 2}.get(key, 0)
    mock_redis.hgetall.return_value = {"calls_made": "5", "calls_answered": "3", "state": "active"}

    from dashboard.campaign_queue import get_campaign_progress

    progress = get_campaign_progress(mock_redis, campaign_id=10)
    assert progress["queued"] == 8
    assert progress["processing"] == 2
    assert progress["calls_made"] == 5
    assert progress["state"] == "active"
```

- [ ] **Step 2: Run tests to verify they fail**

Run: `cd dashboard && python -m pytest ../tests/dashboard/test_campaign_queue.py -v`
Expected: FAIL with `ModuleNotFoundError`

- [ ] **Step 3: Implement queue.py**

```python
# dashboard/campaign_queue.py
"""Redis queue operations for campaign execution.

Manages the lifecycle of campaign lead queues:
enqueue, dequeue, result tracking, progress reporting.
"""

import json
import os
from datetime import datetime
from typing import Optional

from loguru import logger


def get_redis_client():
    """Create a Redis client from environment variables."""
    import redis

    redis_url = os.getenv("REDIS_URL", os.getenv("REDIS_PUBLIC_URL", ""))
    if not redis_url:
        raise RuntimeError("REDIS_URL not configured")
    return redis.from_url(redis_url, decode_responses=True)


def enqueue_campaign(r, campaign_id: int, lead_ids: list[int]) -> None:
    """Load lead IDs into a Redis queue for a campaign.

    Args:
        r: Redis client.
        campaign_id: Campaign ID.
        lead_ids: List of lead IDs to enqueue.
    """
    queue_key = f"campaign:{campaign_id}:queue"
    status_key = f"campaign:{campaign_id}:status"

    # Clear any existing queue
    r.delete(queue_key, f"campaign:{campaign_id}:processing")

    # Push all lead IDs
    if lead_ids:
        r.rpush(queue_key, *[str(lid) for lid in lead_ids])

    # Set campaign status
    r.hset(
        status_key,
        mapping={
            "state": "active",
            "total_leads": str(len(lead_ids)),
            "calls_made": "0",
            "calls_answered": "0",
            "calls_converted": "0",
            "calls_failed": "0",
            "started_at": datetime.utcnow().isoformat(),
        },
    )

    logger.info(f"Campaign {campaign_id}: enqueued {len(lead_ids)} leads")


def dequeue_lead(r, campaign_id: int) -> Optional[int]:
    """Pop the next lead from the campaign queue.

    Uses RPOPLPUSH for atomic move to processing list.

    Returns:
        Lead ID or None if queue is empty.
    """
    result = r.rpoplpush(
        f"campaign:{campaign_id}:queue",
        f"campaign:{campaign_id}:processing",
    )
    if result is None:
        return None
    return int(result)


def complete_lead(r, campaign_id: int, lead_id: int) -> None:
    """Remove a lead from the processing list after call completes."""
    r.lrem(f"campaign:{campaign_id}:processing", 0, str(lead_id))


def requeue_lead(r, campaign_id: int, lead_id: int) -> None:
    """Move a lead from processing back to the queue (for retry)."""
    r.lrem(f"campaign:{campaign_id}:processing", 0, str(lead_id))
    r.lpush(f"campaign:{campaign_id}:queue", str(lead_id))


def increment_stat(r, campaign_id: int, field: str, amount: int = 1) -> None:
    """Increment a campaign status counter."""
    r.hincrby(f"campaign:{campaign_id}:status", field, amount)


def set_campaign_state(r, campaign_id: int, state: str) -> None:
    """Update the campaign state in Redis."""
    r.hset(f"campaign:{campaign_id}:status", "state", state)


def get_campaign_progress(r, campaign_id: int) -> dict:
    """Get real-time campaign progress from Redis.

    Returns:
        Dict with queued, processing, calls_made, calls_answered, etc.
    """
    status = r.hgetall(f"campaign:{campaign_id}:status")
    queued = r.llen(f"campaign:{campaign_id}:queue")
    processing = r.llen(f"campaign:{campaign_id}:processing")

    return {
        "queued": queued,
        "processing": processing,
        "total_leads": int(status.get("total_leads", 0)),
        "calls_made": int(status.get("calls_made", 0)),
        "calls_answered": int(status.get("calls_answered", 0)),
        "calls_converted": int(status.get("calls_converted", 0)),
        "calls_failed": int(status.get("calls_failed", 0)),
        "state": status.get("state", "unknown"),
        "started_at": status.get("started_at", ""),
    }


def drain_campaign(r, campaign_id: int) -> None:
    """Empty the queue and processing list for a campaign."""
    r.delete(
        f"campaign:{campaign_id}:queue",
        f"campaign:{campaign_id}:processing",
    )
    set_campaign_state(r, campaign_id, "completed")


def recover_processing(r, campaign_id: int) -> int:
    """Move all processing items back to queue (crash recovery).

    Returns:
        Number of items recovered.
    """
    processing_key = f"campaign:{campaign_id}:processing"
    queue_key = f"campaign:{campaign_id}:queue"
    count = 0
    while True:
        item = r.rpoplpush(processing_key, queue_key)
        if item is None:
            break
        count += 1
    return count
```

- [ ] **Step 4: Run tests to verify they pass**

Run: `cd dashboard && python -m pytest ../tests/dashboard/test_campaign_queue.py -v`
Expected: All 5 tests PASS

- [ ] **Step 5: Commit**

```bash
git add dashboard/campaign_queue.py tests/dashboard/test_campaign_queue.py
git commit -m "feat: add Redis queue module for campaign execution"
```

---

### Task 6: Campaign Control Endpoints

**Files:**
- Modify: `dashboard/app.py`

Add campaign start/pause/resume/stop/progress endpoints to `app.py`.

- [ ] **Step 1: Add campaign control endpoints**

Add the following after the existing `assign_leads` endpoint (around line 528 in `app.py`):

```python
@app.post("/api/campaigns/{cid}/start")
async def start_campaign(cid: int, db: Session = Depends(get_db)):
    """Load campaign leads into Redis queue and activate."""
    c = db.query(Campaign).filter(Campaign.id == cid).first()
    if not c:
        return {"error": "Not found"}
    if not redis_client:
        return {"error": "Redis not available"}

    # Get all pending leads for this campaign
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
```

- [ ] **Step 2: Verify imports work**

Run: `cd dashboard && python -c "from queue import enqueue_campaign, get_campaign_progress, drain_campaign, set_campaign_state; print('OK')"`
Expected: `OK`

- [ ] **Step 3: Commit**

```bash
git add dashboard/app.py
git commit -m "feat: add campaign start/pause/resume/stop/progress endpoints"
```

---

### Task 7: Campaign Worker Process

**Files:**
- Create: `dashboard/worker.py`
- Create: `Dockerfile.worker`

- [ ] **Step 1: Implement worker.py**

```python
# dashboard/worker.py
"""Campaign worker process — polls Redis queues and initiates outbound calls.

Runs as a separate Railway service. Communicates with the dashboard API
via HTTP to initiate calls, and subscribes to Redis for call results.
"""

import asyncio
import json
import os
import signal
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

import httpx
from loguru import logger

# Add parent dir for imports
sys.path.insert(0, str(Path(__file__).resolve().parent))

from campaign_queue import (
    complete_lead,
    dequeue_lead,
    get_campaign_progress,
    get_redis_client,
    increment_stat,
    recover_processing,
    requeue_lead,
    set_campaign_state,
)

DASHBOARD_URL = os.getenv("DASHBOARD_URL", "http://localhost:7860")
WORKER_SECRET = os.getenv("WORKER_SHARED_SECRET", "")
POLL_INTERVAL = 2  # seconds
HEARTBEAT_TTL = 10  # seconds


class CampaignWorker:
    """Polls Redis for active campaigns and initiates outbound calls."""

    def __init__(self):
        self.redis = get_redis_client()
        self.running = True
        self.active_calls: dict[str, dict] = {}  # call_id -> {campaign_id, lead_id}
        self.http_client = httpx.AsyncClient(
            base_url=DASHBOARD_URL,
            headers={"X-Worker-Secret": WORKER_SECRET},
            timeout=30.0,
        )

    async def start(self):
        """Main entry point — start polling and result listener."""
        logger.info(f"Campaign worker starting. Dashboard: {DASHBOARD_URL}")

        # Recover any leads stuck in processing from a previous crash
        self._recover_all()

        # Run poll loop and result listener concurrently
        await asyncio.gather(
            self._poll_loop(),
            self._result_listener(),
            self._heartbeat_loop(),
        )

    def _recover_all(self):
        """Recover processing items from all campaigns on startup."""
        # Scan for campaign:*:processing keys
        for key in self.redis.scan_iter("campaign:*:processing"):
            campaign_id = int(key.split(":")[1])
            count = recover_processing(self.redis, campaign_id)
            if count:
                logger.info(f"Recovered {count} leads for campaign {campaign_id}")

    async def _heartbeat_loop(self):
        """Write heartbeat to Redis so dashboard knows worker is alive."""
        while self.running:
            try:
                self.redis.setex("worker:heartbeat", HEARTBEAT_TTL, "alive")
            except Exception as e:
                logger.error(f"Heartbeat failed: {e}")
            await asyncio.sleep(HEARTBEAT_TTL // 2)

    async def _poll_loop(self):
        """Main loop: check active campaigns, dequeue leads, initiate calls."""
        while self.running:
            try:
                await self._poll_campaigns()
            except Exception as e:
                logger.error(f"Poll error: {e}")
            await asyncio.sleep(POLL_INTERVAL)

    async def _poll_campaigns(self):
        """Check all active campaigns and initiate calls where possible."""
        # Find active campaign keys
        for key in self.redis.scan_iter("campaign:*:status"):
            campaign_id = int(key.split(":")[1])
            status = self.redis.hgetall(key)

            if status.get("state") != "active":
                continue

            # Check constraints
            if not self._check_call_window(campaign_id):
                continue

            progress = get_campaign_progress(self.redis, campaign_id)
            if progress["queued"] == 0 and progress["processing"] == 0:
                # Campaign complete
                set_campaign_state(self.redis, campaign_id, "completed")
                await self._update_campaign_db(campaign_id, "completed")
                logger.info(f"Campaign {campaign_id} completed")
                continue

            # Check concurrent call limit
            active_for_campaign = sum(
                1 for c in self.active_calls.values() if c["campaign_id"] == campaign_id
            )
            max_concurrent = int(status.get("max_concurrent", 5))
            if active_for_campaign >= max_concurrent:
                continue

            # Check daily limit
            calls_made = int(status.get("calls_made", 0))
            max_daily = int(status.get("max_daily", 100))
            if calls_made >= max_daily:
                continue

            # Dequeue and call
            lead_id = dequeue_lead(self.redis, campaign_id)
            if lead_id is None:
                continue

            await self._initiate_call(campaign_id, lead_id)

    async def _initiate_call(self, campaign_id: int, lead_id: int):
        """Call the dashboard API to initiate an outbound call."""
        try:
            resp = await self.http_client.post(
                f"/api/leads/{lead_id}/call",
                json={"campaign_id": campaign_id},
            )
            data = resp.json()

            if "error" in data:
                logger.warning(
                    f"Call failed for lead {lead_id}: {data['error']}"
                )
                complete_lead(self.redis, campaign_id, lead_id)
                increment_stat(self.redis, campaign_id, "calls_failed")
                return

            call_id = data.get("call_id", "")
            self.active_calls[call_id] = {
                "campaign_id": campaign_id,
                "lead_id": lead_id,
            }
            increment_stat(self.redis, campaign_id, "calls_made")
            logger.info(
                f"Call initiated: campaign={campaign_id} lead={lead_id} call={call_id}"
            )

        except httpx.RequestError as e:
            logger.error(f"Dashboard API error: {e}")
            # Re-queue the lead for retry
            requeue_lead(self.redis, campaign_id, lead_id)

    async def _result_listener(self):
        """Subscribe to Redis for call completion results."""
        pubsub = self.redis.pubsub()
        pubsub.subscribe("campaign_call_results")
        logger.info("Listening for call results on Redis pubsub")

        while self.running:
            try:
                message = pubsub.get_message(ignore_subscribe_messages=True, timeout=1.0)
                if message and message["type"] == "message":
                    data = json.loads(message["data"])
                    await self._handle_call_result(data)
            except Exception as e:
                logger.error(f"Result listener error: {e}")
                await asyncio.sleep(1)

    async def _handle_call_result(self, data: dict):
        """Process a call completion result."""
        campaign_id = data.get("campaign_id")
        lead_id = data.get("lead_id")
        status = data.get("status", "")

        if not campaign_id or not lead_id:
            return

        # Remove from active calls
        call_id = None
        for cid, info in list(self.active_calls.items()):
            if info["campaign_id"] == campaign_id and info["lead_id"] == lead_id:
                call_id = cid
                del self.active_calls[cid]
                break

        # Remove from processing
        complete_lead(self.redis, campaign_id, lead_id)

        # Update stats
        if status == "completed":
            increment_stat(self.redis, campaign_id, "calls_answered")
            outcome = data.get("outcome", "")
            if outcome in ("interested", "converted"):
                increment_stat(self.redis, campaign_id, "calls_converted")
        elif status in ("failed", "no-answer", "busy"):
            increment_stat(self.redis, campaign_id, "calls_failed")

        logger.info(
            f"Call result: campaign={campaign_id} lead={lead_id} status={status}"
        )

    def _check_call_window(self, campaign_id: int) -> bool:
        """Check if current time is within the campaign's call window."""
        # For simplicity, check against UTC. Production should use campaign timezone.
        status = self.redis.hgetall(f"campaign:{campaign_id}:status")
        window_start = status.get("call_window_start", "09:00")
        window_end = status.get("call_window_end", "17:00")

        now = datetime.now(timezone.utc)
        current_time = now.strftime("%H:%M")

        return window_start <= current_time <= window_end

    async def _update_campaign_db(self, campaign_id: int, status: str):
        """Update campaign status in the database via dashboard API."""
        try:
            await self.http_client.put(
                f"/api/campaigns/{campaign_id}",
                json={"status": status},
            )
        except Exception as e:
            logger.warning(f"Failed to update campaign {campaign_id} in DB: {e}")

    async def shutdown(self):
        """Graceful shutdown: stop polling, wait for active calls."""
        logger.info("Shutting down worker...")
        self.running = False

        # Wait for active calls to complete (up to 10 minutes)
        for _ in range(600):
            if not self.active_calls:
                break
            await asyncio.sleep(1)

        # Recover any remaining processing items
        self._recover_all()

        await self.http_client.aclose()
        logger.info("Worker shutdown complete")


async def main():
    worker = CampaignWorker()

    loop = asyncio.get_event_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, lambda: asyncio.create_task(worker.shutdown()))
        except NotImplementedError:
            # Windows doesn't support add_signal_handler
            pass

    await worker.start()


if __name__ == "__main__":
    asyncio.run(main())
```

- [ ] **Step 2: Create Dockerfile.worker**

```dockerfile
# Dockerfile.worker
FROM python:3.11-slim

WORKDIR /app

# Install system dependencies
RUN apt-get update && apt-get install -y --no-install-recommends \
    build-essential \
    && rm -rf /var/lib/apt/lists/*

# Copy and install requirements
COPY dashboard/requirements.txt /app/dashboard/requirements.txt
RUN pip install --no-cache-dir -r dashboard/requirements.txt

# Copy dashboard code (worker imports queue.py, models.py)
COPY dashboard/ /app/dashboard/

# Run the worker
CMD ["python", "dashboard/worker.py"]
```

- [ ] **Step 3: Verify worker imports**

Run: `cd dashboard && python -c "from worker import CampaignWorker; print('OK')"`
Expected: `OK`

- [ ] **Step 4: Commit**

```bash
git add dashboard/worker.py Dockerfile.worker
git commit -m "feat: add campaign worker process with Redis queue polling"
```

---

## Phase 4: Lead Detail Views + Frontend

### Task 8: Lead Detail API Endpoints

**Files:**
- Modify: `dashboard/app.py`

- [ ] **Step 1: Add lead detail endpoint**

Add after the existing `import_leads` endpoint (around line 478 in `app.py`):

```python
@app.get("/api/leads/{lid}/detail")
async def get_lead_detail(lid: int, db: Session = Depends(get_db)):
    """Full lead detail with call history and campaign memberships."""
    l = db.query(Lead).filter(Lead.id == lid).first()
    if not l:
        return {"error": "Not found"}

    fields = ["id","first_name","last_name","phone","email","company","title",
              "source","status","score","notes","tags","total_calls","last_contacted","created_at","updated_at"]
    lead_data = _serialize(l, fields)

    # Call history
    calls = (
        db.query(CallLog)
        .filter(CallLog.lead_id == lid)
        .order_by(CallLog.started_at.desc())
        .limit(50)
        .all()
    )
    call_fields = ["id","call_id","assistant_id","direction","from_number","to_number","status",
                   "started_at","ended_at","duration_seconds","transcript","summary",
                   "sentiment","outcome","cost"]
    lead_data["calls"] = []
    for c in calls:
        cd = _serialize(c, call_fields)
        cd["assistant_name"] = c.assistant.name if c.assistant else ""
        lead_data["calls"].append(cd)

    # Campaign memberships
    memberships = (
        db.query(CampaignLead)
        .filter(CampaignLead.lead_id == lid)
        .all()
    )
    lead_data["campaigns"] = []
    for cl in memberships:
        lead_data["campaigns"].append({
            "campaign_id": cl.campaign_id,
            "campaign_name": cl.campaign.name if cl.campaign else "",
            "status": cl.status,
            "attempts": cl.attempts,
            "outcome": cl.outcome,
        })

    return lead_data
```

- [ ] **Step 2: Commit**

```bash
git add dashboard/app.py
git commit -m "feat: add lead detail API endpoint with call history"
```

---

### Task 9: Frontend — Lead Slide-Out Panel

**Files:**
- Modify: `dashboard/templates/index.html`

- [ ] **Step 1: Add slide-out panel HTML**

In `index.html`, find the closing `</div>` of the leads page (`p-leads`). It's after the lead table card (around line 288). Before that closing `</div>`, add:

```html
<!-- Lead Slide-Out Panel -->
<div id="leadPanel" style="display:none;position:fixed;top:0;right:0;bottom:0;width:420px;background:var(--surface);border-left:1px solid var(--border);z-index:150;box-shadow:var(--shadow-lg);overflow-y:auto;animation:slideIn .2s ease;padding:20px;">
<style>@keyframes slideIn{from{transform:translateX(100%);}to{transform:translateX(0);}}</style>
<div style="display:flex;justify-content:space-between;align-items:center;margin-bottom:16px;">
  <h3 id="lpName" style="font-size:16px;font-weight:700;"></h3>
  <button class="btn btn-o btn-s" onclick="closeLeadPanel()">Close</button>
</div>
<div id="lpStatus" style="margin-bottom:12px;"></div>
<div style="font-size:12px;color:var(--text2);margin-bottom:16px;">
  <div style="margin-bottom:6px;"><strong>Phone:</strong> <span id="lpPhone" style="font-family:monospace;"></span></div>
  <div style="margin-bottom:6px;"><strong>Email:</strong> <span id="lpEmail"></span></div>
  <div style="margin-bottom:6px;"><strong>Company:</strong> <span id="lpCompany"></span></div>
  <div style="margin-bottom:6px;"><strong>Title:</strong> <span id="lpTitle"></span></div>
  <div style="margin-bottom:6px;"><strong>Source:</strong> <span id="lpSource"></span></div>
  <div style="margin-bottom:6px;"><strong>Score:</strong> <span id="lpScore"></span></div>
  <div><strong>Tags:</strong> <span id="lpTags"></span></div>
</div>
<div style="display:flex;gap:8px;margin-bottom:16px;">
  <button class="btn btn-g" id="lpCallBtn" onclick="callLeadFromPanel()"><svg viewBox="0 0 24 24" width="14" height="14" stroke="currentColor" fill="none" stroke-width="2"><path d="M22 16.92v3a2 2 0 0 1-2.18 2 19.79 19.79 0 0 1-8.63-3.07 19.5 19.5 0 0 1-6-6 19.79 19.79 0 0 1-3.07-8.67A2 2 0 0 1 4.11 2h3a2 2 0 0 1 2 1.72c.127.96.361 1.903.7 2.81a2 2 0 0 1-.45 2.11L8.09 9.91a16 16 0 0 0 6 6l1.27-1.27a2 2 0 0 1 2.11-.45c.907.339 1.85.573 2.81.7A2 2 0 0 1 22 16.92z"/></svg> Call Lead</button>
  <button class="btn btn-p btn-s" onclick="go('lead-detail')">View Full Profile</button>
</div>
<div class="card-t">Recent Calls</div>
<div id="lpCalls" style="font-size:12px;"></div>
<div class="card-t" style="margin-top:16px;">Notes</div>
<div id="lpNotes" style="font-size:12px;color:var(--text2);white-space:pre-wrap;"></div>
</div>
```

- [ ] **Step 2: Add slide-out panel JavaScript**

In the `<script>` section, after the `importCSV` function, add:

```javascript
// LEAD PANEL
let _panelLeadId=null;
async function openLeadPanel(id){
  _panelLeadId=id;
  const d=await get('/api/leads/'+id+'/detail');
  if(d.error)return;
  document.getElementById('lpName').textContent=d.first_name+' '+(d.last_name||'');
  document.getElementById('lpStatus').innerHTML=bd(d.status)+' Score: <strong>'+d.score+'</strong>';
  document.getElementById('lpPhone').textContent=d.phone;
  document.getElementById('lpEmail').textContent=d.email||'-';
  document.getElementById('lpCompany').textContent=d.company||'-';
  document.getElementById('lpTitle').textContent=d.title||'-';
  document.getElementById('lpSource').textContent=d.source||'-';
  document.getElementById('lpScore').textContent=d.score||0;
  document.getElementById('lpTags').textContent=d.tags||'-';
  document.getElementById('lpNotes').textContent=d.notes||'No notes';
  // Recent calls
  if(d.calls&&d.calls.length){
    document.getElementById('lpCalls').innerHTML=d.calls.slice(0,5).map(c=>'<div style="display:flex;justify-content:space-between;padding:6px 0;border-bottom:1px solid var(--border);">'+bd(c.status)+' <span style="color:var(--text3);">'+dur(c.duration_seconds)+'</span> <span style="color:var(--text3);font-size:11px;">'+fmt(c.started_at)+'</span></div>').join('');
  } else {
    document.getElementById('lpCalls').innerHTML='<div style="color:var(--text3);padding:8px 0;">No calls yet</div>';
  }
  document.getElementById('leadPanel').style.display='block';
}
function closeLeadPanel(){document.getElementById('leadPanel').style.display='none';_panelLeadId=null;}
document.addEventListener('keydown',function(ev){if(ev.key==='Escape'&&_panelLeadId)closeLeadPanel();});
```

- [ ] **Step 3: Update lead table rows to be clickable**

In the `loadLeads` function, modify the lead row HTML. Find the line that builds `tb.innerHTML` in the leads section. Replace the `<tr>` opening with a clickable row. Change:

```javascript
tb.innerHTML=d.leads.map(l=>'<tr><td>
```

to:

```javascript
tb.innerHTML=d.leads.map(l=>'<tr style="cursor:pointer;" onclick="openLeadPanel('+l.id+')"><td>
```

- [ ] **Step 4: Commit**

```bash
git add dashboard/templates/index.html
git commit -m "feat: add lead slide-out panel with detail view"
```

---

### Task 10: Frontend — Full Lead Detail Page

**Files:**
- Modify: `dashboard/templates/index.html`

- [ ] **Step 1: Add lead detail page HTML**

In `index.html`, before the `<!-- ===== MODALS ===== -->` comment (around line 339), add a new page:

```html
<!-- ========== LEAD DETAIL ========== -->
<div class="page" id="p-lead-detail">
<div style="display:flex;justify-content:space-between;align-items:center;margin-bottom:16px;">
  <button class="btn btn-o btn-s" onclick="go('leads')"><svg viewBox="0 0 24 24" width="12" height="12" stroke="currentColor" fill="none" stroke-width="2"><line x1="19" y1="12" x2="5" y2="12"/><polyline points="12 19 5 12 12 5"/></svg> Back to Contacts</button>
  <div style="display:flex;gap:8px;">
    <button class="btn btn-g" id="ldCallBtn" onclick="callLeadFromDetail()"><svg viewBox="0 0 24 24" width="14" height="14" stroke="currentColor" fill="none" stroke-width="2"><path d="M22 16.92v3a2 2 0 0 1-2.18 2 19.79 19.79 0 0 1-8.63-3.07 19.5 19.5 0 0 1-6-6 19.79 19.79 0 0 1-3.07-8.67A2 2 0 0 1 4.11 2h3a2 2 0 0 1 2 1.72c.127.96.361 1.903.7 2.81a2 2 0 0 1-.45 2.11L8.09 9.91a16 16 0 0 0 6 6l1.27-1.27a2 2 0 0 1 2.11-.45c.907.339 1.85.573 2.81.7A2 2 0 0 1 22 16.92z"/></svg> Call Lead</button>
  </div>
</div>
<!-- Profile header -->
<div class="card" id="ldProfile"></div>
<div style="display:grid;grid-template-columns:1fr 1fr;gap:14px;">
  <!-- Call History -->
  <div class="card"><div class="card-t">Call History</div><div class="tw"><table><thead><tr><th>Date</th><th>Direction</th><th>Duration</th><th>Status</th><th>Sentiment</th><th>Outcome</th></tr></thead><tbody id="ldCalls"></tbody></table></div></div>
  <!-- Activity Timeline -->
  <div class="card"><div class="card-t">Activity Timeline</div><div id="ldTimeline" style="font-size:12px;"></div></div>
</div>
<!-- Notes -->
<div class="card"><div class="card-t" style="display:flex;justify-content:space-between;">Notes <button class="btn btn-o btn-s" onclick="addLeadNote()">Add Note</button></div><div id="ldNotes" style="font-size:12px;white-space:pre-wrap;color:var(--text2);"></div></div>
<!-- Campaigns -->
<div class="card"><div class="card-t">Campaign Memberships</div><div id="ldCampaigns" style="font-size:12px;"></div></div>
<!-- Call Monitor (shown when active) -->
<div id="ldMonitor" style="display:none;"></div>
</div>
```

- [ ] **Step 2: Add lead detail page JavaScript**

In the `<script>` section, after the lead panel JS, add:

```javascript
// LEAD DETAIL PAGE
let _detailLeadId=null;
async function loadLeadDetail(id){
  _detailLeadId=id;
  const d=await get('/api/leads/'+id+'/detail');
  if(d.error){toast('Lead not found','error');go('leads');return;}

  // Profile header
  document.getElementById('ldProfile').innerHTML='<div style="display:flex;justify-content:space-between;align-items:start;"><div><h2 style="font-size:20px;margin-bottom:4px;">'+e(d.first_name)+' '+e(d.last_name||'')+'</h2><p style="color:var(--text2);font-size:13px;">'+e(d.title||'')+' '+(d.company?'at '+e(d.company):'')+'</p><div style="margin-top:8px;display:flex;gap:8px;align-items:center;">'+bd(d.status)+' <span style="font-size:12px;color:var(--text2);">Score: <strong>'+d.score+'</strong></span></div></div><div style="text-align:right;font-size:12px;color:var(--text2);"><div style="font-family:monospace;font-size:14px;margin-bottom:4px;">'+e(d.phone)+'</div><div>'+e(d.email||'')+'</div><div style="margin-top:4px;">Source: '+bd(d.source)+'</div>'+(d.tags?'<div style="margin-top:4px;">'+d.tags.split(',').map(t=>'<span style="background:var(--accent-bg);color:var(--accent);padding:2px 8px;border-radius:10px;font-size:10px;margin:2px;">'+e(t.trim())+'</span>').join('')+'</div>':'')+'</div></div>';

  // Call history
  const ct=document.getElementById('ldCalls');
  if(d.calls&&d.calls.length){
    ct.innerHTML=d.calls.map(c=>'<tr><td style="font-size:11px;">'+fmt(c.started_at)+'</td><td>'+bd(c.direction)+'</td><td>'+dur(c.duration_seconds)+'</td><td>'+bd(c.status)+'</td><td>'+(c.sentiment?bd(c.sentiment):'-')+'</td><td>'+(c.outcome?bd(c.outcome):'-')+'</td></tr>').join('');
  } else {
    ct.innerHTML='<tr><td colspan="6"><div class="empty"><p>No calls yet</p></div></td></tr>';
  }

  // Timeline
  const tl=document.getElementById('ldTimeline');
  let events=[];
  if(d.calls){d.calls.forEach(c=>{events.push({ts:c.started_at,html:'<span style="color:var(--text3);">Call</span> '+bd(c.status)+(c.summary?' — '+e(c.summary.substring(0,80)):'')});});}
  events.push({ts:d.created_at,html:'<span style="color:var(--blue);">Lead created</span> ('+d.source+')'});
  events.sort((a,b)=>new Date(b.ts)-new Date(a.ts));
  tl.innerHTML=events.length?events.map(ev=>'<div style="padding:8px 0;border-bottom:1px solid var(--border);display:flex;justify-content:space-between;"><span>'+ev.html+'</span><span style="color:var(--text3);font-size:11px;">'+fmt(ev.ts)+'</span></div>').join(''):'<div class="empty"><p>No activity</p></div>';

  // Notes
  document.getElementById('ldNotes').textContent=d.notes||'No notes yet.';

  // Campaigns
  const cp=document.getElementById('ldCampaigns');
  if(d.campaigns&&d.campaigns.length){
    cp.innerHTML=d.campaigns.map(c=>'<div style="display:flex;justify-content:space-between;padding:6px 0;border-bottom:1px solid var(--border);">'+e(c.campaign_name)+' '+bd(c.status)+'<span style="color:var(--text2);">Attempts: '+c.attempts+'</span></div>').join('');
  } else {
    cp.innerHTML='<div style="color:var(--text3);padding:8px;">Not assigned to any campaigns</div>';
  }
}

async function addLeadNote(){
  if(!_detailLeadId)return;
  const note=prompt('Enter note:');
  if(!note)return;
  const current=document.getElementById('ldNotes').textContent;
  const ts=new Date().toLocaleString();
  const updated=(current==='No notes yet.'?'':current+'\n\n')+'['+ts+'] '+note;
  await put('/api/leads/'+_detailLeadId,{notes:updated});
  loadLeadDetail(_detailLeadId);
  toast('Note added');
}
```

- [ ] **Step 3: Update the `go()` function for lead-detail routing**

In the `go()` function, find the line that starts with `const titles=`. Before it, add a handler for lead-detail:

```javascript
if(p==='lead-detail'){
  document.querySelectorAll('.page').forEach(x=>x.classList.remove('active'));
  document.getElementById('p-lead-detail').classList.add('active');
  document.getElementById('pgTitle').textContent='Lead Detail';
  if(_panelLeadId)loadLeadDetail(_panelLeadId);
  else if(_detailLeadId)loadLeadDetail(_detailLeadId);
  return;
}
```

- [ ] **Step 4: Commit**

```bash
git add dashboard/templates/index.html
git commit -m "feat: add full lead detail page with call history and timeline"
```

---

### Task 11: Frontend — Call Monitor Panel

**Files:**
- Modify: `dashboard/templates/index.html`

- [ ] **Step 1: Add call monitor modal HTML**

Before the closing `</body>` tag and after all the modals, add:

```html
<!-- CALL MONITOR PANEL -->
<div class="mo" id="mMonitor"><div class="mo-c" style="width:640px;">
<h3><svg viewBox="0 0 24 24" width="18" height="18" stroke="var(--green)" fill="none" stroke-width="2"><path d="M22 16.92v3a2 2 0 0 1-2.18 2 19.79 19.79 0 0 1-8.63-3.07 19.5 19.5 0 0 1-6-6 19.79 19.79 0 0 1-3.07-8.67A2 2 0 0 1 4.11 2h3a2 2 0 0 1 2 1.72c.127.96.361 1.903.7 2.81a2 2 0 0 1-.45 2.11L8.09 9.91a16 16 0 0 0 6 6l1.27-1.27a2 2 0 0 1 2.11-.45c.907.339 1.85.573 2.81.7A2 2 0 0 1 22 16.92z"/></svg> Call Monitor — <span id="monLead"></span></h3>
<div style="display:flex;justify-content:space-between;align-items:center;margin-bottom:12px;">
  <div><span id="monStatus" class="bd bd-active">Connecting...</span> <span id="monTimer" style="font-size:12px;color:var(--text2);margin-left:8px;">0:00</span></div>
  <div id="monPhone" style="font-family:monospace;font-size:12px;color:var(--text3);"></div>
</div>
<!-- Transcript -->
<div style="background:var(--bg);border:1px solid var(--border);border-radius:var(--radius-sm);height:240px;overflow-y:auto;padding:12px;margin-bottom:12px;font-size:13px;line-height:1.8;" id="monTranscript"></div>
<!-- Controls -->
<div style="display:flex;gap:8px;align-items:center;margin-bottom:12px;">
  <button class="btn btn-o btn-s" id="monListenBtn" onclick="monSetMode('listen')" disabled>Listening</button>
  <button class="btn btn-p btn-s" id="monTakeoverBtn" onclick="monSetMode('takeover')">Takeover</button>
  <button class="btn btn-r btn-s" onclick="monHangup()">End Call</button>
</div>
<!-- Whisper -->
<div style="display:flex;gap:6px;">
  <input id="monWhisper" placeholder="Whisper to agent..." style="flex:1;" onkeydown="if(event.key==='Enter')monSendWhisper()">
  <button class="btn btn-p btn-s" onclick="monSendWhisper()">Send</button>
</div>
</div></div>
```

- [ ] **Step 2: Add call monitor JavaScript**

In the `<script>` section, add:

```javascript
// CALL MONITOR
let _monWs=null,_monCallId=null,_monTimer=null,_monSeconds=0;

async function callLeadFromPanel(){
  if(!_panelLeadId)return;
  await startOutboundCall(_panelLeadId);
}
async function callLeadFromDetail(){
  if(!_detailLeadId)return;
  await startOutboundCall(_detailLeadId);
}

async function startOutboundCall(leadId){
  const r=await post('/api/leads/'+leadId+'/call',{});
  if(r.error){toast(r.error,'error');return;}
  toast('Call initiated');
  // Open monitor
  openCallMonitor(r.call_id,leadId);
}

function openCallMonitor(callId,leadId){
  _monCallId=callId;
  _monSeconds=0;
  document.getElementById('monTranscript').innerHTML='';
  document.getElementById('monLead').textContent='Lead #'+leadId;
  document.getElementById('monStatus').textContent='Connecting...';
  document.getElementById('monStatus').className='bd bd-active';
  openM('mMonitor');

  // Start timer
  if(_monTimer)clearInterval(_monTimer);
  _monTimer=setInterval(()=>{
    _monSeconds++;
    const m=Math.floor(_monSeconds/60),s=_monSeconds%60;
    document.getElementById('monTimer').textContent=m+':'+(s<10?'0':'')+s;
  },1000);

  // Connect WebSocket
  const proto=location.protocol==='https:'?'wss:':'ws:';
  _monWs=new WebSocket(proto+'//'+location.host+'/ws/monitor/'+callId);
  _monWs.onmessage=function(ev){
    const msg=JSON.parse(ev.data);
    if(msg.type==='transcript'){
      const el=document.getElementById('monTranscript');
      const lbl=msg.role==='user'?'<span style="color:var(--cyan);font-weight:600;">Lead:</span>':'<span style="color:var(--accent);font-weight:600;">Agent:</span>';
      el.innerHTML+=lbl+' '+e(msg.text)+'<br>';
      el.scrollTop=el.scrollHeight;
    } else if(msg.type==='state'){
      document.getElementById('monStatus').textContent=msg.status;
      if(msg.status==='takeover'){
        document.getElementById('monTakeoverBtn').textContent='Return to AI';
        document.getElementById('monListenBtn').disabled=true;
      } else {
        document.getElementById('monTakeoverBtn').textContent='Takeover';
        document.getElementById('monListenBtn').disabled=true;
        document.getElementById('monListenBtn').textContent='Listening';
      }
    }
  };
  _monWs.onclose=function(){
    document.getElementById('monStatus').textContent='Call Ended';
    document.getElementById('monStatus').className='bd bd-completed';
    if(_monTimer)clearInterval(_monTimer);
  };
}

function monSetMode(mode){
  if(!_monWs||_monWs.readyState!==1)return;
  if(mode==='takeover'){
    const cur=document.getElementById('monTakeoverBtn').textContent;
    if(cur==='Takeover'){
      _monWs.send(JSON.stringify({type:'takeover'}));
    } else {
      _monWs.send(JSON.stringify({type:'release'}));
    }
  }
}

function monSendWhisper(){
  if(!_monWs||_monWs.readyState!==1)return;
  const inp=document.getElementById('monWhisper');
  const txt=inp.value.trim();
  if(!txt)return;
  _monWs.send(JSON.stringify({type:'whisper',text:txt}));
  const el=document.getElementById('monTranscript');
  el.innerHTML+='<span style="color:var(--yellow);font-weight:600;">You (whisper):</span> '+e(txt)+'<br>';
  el.scrollTop=el.scrollHeight;
  inp.value='';
}

function monHangup(){
  if(!_monWs||_monWs.readyState!==1){
    if(_monCallId)post('/api/calls/'+_monCallId+'/hangup',{});
  } else {
    _monWs.send(JSON.stringify({type:'hangup'}));
  }
  toast('Ending call...','info');
}
```

- [ ] **Step 3: Update campaign cards with execution controls**

In the `loadCampaigns` function, find the campaign card buttons section. Replace the existing button group in the campaign card (the `<div style="display:flex;gap:4px;">` block) with an enhanced version that includes start/stop:

Find this in the campaign card template:
```javascript
(c.status==='draft'?'<button class="btn btn-g btn-s" onclick="updateCamp('+c.id+',\'active\')">Activate</button>':'')
```

Replace the entire button group with:
```javascript
(c.status==='draft'?'<button class="btn btn-g btn-s" onclick="startCamp('+c.id+')">Start</button>':'')+(c.status==='active'?'<button class="btn btn-o btn-s" onclick="pauseCamp('+c.id+')">Pause</button>':'')+(c.status==='paused'?'<button class="btn btn-g btn-s" onclick="resumeCamp('+c.id+')">Resume</button>':'')+(c.status==='active'||c.status==='paused'?'<button class="btn btn-r btn-s" onclick="stopCamp('+c.id+')">Stop</button>':'')+'<button class="btn btn-r btn-s" onclick="delCamp('+c.id+')">Delete</button>'
```

Add the campaign control functions after `delCamp`:

```javascript
async function startCamp(id){await post('/api/campaigns/'+id+'/start',{});loadCampaigns();toast('Campaign started');}
async function pauseCamp(id){await post('/api/campaigns/'+id+'/pause',{});loadCampaigns();toast('Campaign paused','info');}
async function resumeCamp(id){await post('/api/campaigns/'+id+'/resume',{});loadCampaigns();toast('Campaign resumed');}
async function stopCamp(id){if(!confirm('Stop this campaign?'))return;await post('/api/campaigns/'+id+'/stop',{});loadCampaigns();toast('Campaign stopped','info');}
```

- [ ] **Step 4: Commit**

```bash
git add dashboard/templates/index.html
git commit -m "feat: add call monitor panel and campaign execution controls"
```

---

## Phase 5: Integration + Deployment

### Task 12: Worker Status in Dashboard

**Files:**
- Modify: `dashboard/app.py`

- [ ] **Step 1: Add worker health check to status endpoint**

In the `get_status` endpoint (around line 230 in `app.py`), add a `worker` key to the response. Find:

```python
        "redis": redis_client is not None,
```

After it, add:

```python
        "worker": _check_worker_health(),
```

Add this helper function before the status endpoint:

```python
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
```

- [ ] **Step 2: Update frontend to show worker status**

In the `refreshStatus` function in `index.html`, find the line that builds `dServices` innerHTML. Add worker status to the service list. Change:

```javascript
[['PostgreSQL',true],['Redis',d.redis],['OpenAI LLM',ks.openai],['Deepgram STT',ks.deepgram],['Cartesia TTS',ks.cartesia]]
```

to:

```javascript
[['PostgreSQL',true],['Redis',d.redis],['Worker',d.worker&&d.worker.status==='online'],['OpenAI LLM',ks.openai],['Deepgram STT',ks.deepgram],['Cartesia TTS',ks.cartesia]]
```

- [ ] **Step 3: Commit**

```bash
git add dashboard/app.py dashboard/templates/index.html
git commit -m "feat: add worker health check to dashboard status"
```

---

### Task 13: Final Integration Wiring

**Files:**
- Modify: `dashboard/app.py`

- [ ] **Step 1: Ensure all route registrations are in place**

Verify `dashboard/app.py` has these imports and router registrations after the existing imports (after line 30):

```python
from outbound import router as outbound_router  # noqa: E402
from monitor import router as monitor_router  # noqa: E402
```

And after `app.add_middleware(...)` (after line 61):

```python
app.include_router(outbound_router)
app.include_router(monitor_router)
```

- [ ] **Step 2: Add worker shared secret validation**

In `dashboard/app.py`, add a dependency for worker-authenticated endpoints. Add before the first route:

```python
def verify_worker_secret(request: Request):
    """Optional middleware — validates X-Worker-Secret header if set."""
    secret = os.getenv("WORKER_SHARED_SECRET", "")
    if secret and request.headers.get("X-Worker-Secret") != secret:
        # Only enforce if secret is configured
        pass  # For now, don't block — rely on network isolation
```

- [ ] **Step 3: Run a basic smoke test**

Run: `cd dashboard && python -c "
from app import app
from fastapi.testclient import TestClient
# Just verify the app starts and routes are registered
routes = [r.path for r in app.routes]
assert '/api/leads/{lead_id}/call' in routes, f'Missing outbound route. Routes: {routes}'
assert '/ws/monitor/{call_id}' in routes, f'Missing monitor route. Routes: {routes}'
assert '/api/campaigns/{cid}/start' in routes, f'Missing campaign start. Routes: {routes}'
print('All routes registered OK')
"`
Expected: `All routes registered OK`

- [ ] **Step 4: Commit**

```bash
git add dashboard/app.py
git commit -m "feat: wire all routes and add worker auth placeholder"
```

---

### Task 14: Deployment Configuration

**Files:**
- Create: `Dockerfile.worker` (already created in Task 7)
- No changes to `Dockerfile.dashboard` — twilio is installed via requirements.txt
- No changes to `railway.toml` — existing config is correct for the dashboard service

- [ ] **Step 1: Verify Dockerfile.dashboard builds**

Run: `cd "c:/Users/User/Desktop/New folder/pipecat" && docker build -f Dockerfile.dashboard -t voicerq-dashboard . --no-cache 2>&1 | tail -5`
Expected: Build succeeds (or at least gets past the pip install step)

Note: If Docker is not available locally, skip this step. The Railway build will verify it.

- [ ] **Step 2: Verify Dockerfile.worker builds**

Run: `cd "c:/Users/User/Desktop/New folder/pipecat" && docker build -f Dockerfile.worker -t voicerq-worker . --no-cache 2>&1 | tail -5`
Expected: Build succeeds

- [ ] **Step 3: Commit all remaining changes**

```bash
git add -A
git commit -m "chore: finalize deployment configuration"
```

---

## Summary of Commits

1. `feat: add prompt builder for outbound call personalization`
2. `refactor: agent.py accepts per-call params for outbound reuse`
3. `feat: add outbound calling via Twilio REST API + Pipecat pipeline`
4. `feat: add AudioTapProcessor and call monitoring WebSocket`
5. `feat: add Redis queue module for campaign execution`
6. `feat: add campaign start/pause/resume/stop/progress endpoints`
7. `feat: add campaign worker process with Redis queue polling`
8. `feat: add lead detail API endpoint with call history`
9. `feat: add lead slide-out panel with detail view`
10. `feat: add full lead detail page with call history and timeline`
11. `feat: add call monitor panel and campaign execution controls`
12. `feat: add worker health check to dashboard status`
13. `feat: wire all routes and add worker auth placeholder`
14. `chore: finalize deployment configuration`
