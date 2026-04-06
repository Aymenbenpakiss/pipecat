# VoiceRQ Full Platform Design

**Date:** 2026-04-06
**Status:** Approved
**Scope:** Outbound calling, browser call monitoring, campaign execution engine, lead detail views, two-service Railway deployment

## Overview

VoiceRQ is a voice AI platform built on Pipecat. The existing codebase has a FastAPI dashboard with CRUD for assistants, leads, campaigns, phone numbers, call logs, knowledge bases, and webhooks. It handles inbound Twilio calls via a Pipecat pipeline connected over WebSocket.

This design adds:
1. **Outbound calling** — initiate AI agent calls to leads via Twilio REST API + Pipecat pipeline
2. **Browser call monitoring** — listen-in, whisper-to-agent, takeover, and end-call controls
3. **Campaign execution engine** — Redis-backed job queue that auto-dials through lead lists
4. **Lead detail views** — slide-out panel + full profile page with call history and activity timeline
5. **Two-service deployment** — dashboard + separate campaign worker on Railway

## Architecture Approach

**Pipecat-native for everything.** Both inbound and outbound calls use Pipecat pipelines connected to Twilio via WebSocket media streams. No Twilio Conference API — all audio routing happens within Pipecat processors. Browser monitoring uses an audio tap processor that copies frames to a side-channel WebSocket.

## 1. Outbound Calling Engine

### Call Flow

1. Dashboard sends `POST /api/leads/{id}/call` (with optional `assistant_id` and `campaign_id`)
2. Backend calls **Twilio REST API** (`client.calls.create()`) to dial the lead's phone
   - `to`: lead's phone number
   - `from`: selected phone number (from PhoneNumber table)
   - `url`: `https://{host}/twilio-outbound-webhook?call_id={uuid}`
3. Twilio dials the lead, on answer hits the webhook
4. Webhook returns TwiML: `<Connect><Stream url="wss://{host}/ws/outbound/{call_id}"></Stream></Connect>`
5. Pipecat pipeline spins up on the WebSocket with personalized context
6. Pipeline runs until call ends (lead hangs up, agent ends call, or max duration)

### Prompt Personalization

Three-layer prompt assembly:

```
Layer 1: Assistant base system prompt
  "You are a friendly sales representative for Acme Corp..."

Layer 2: Campaign context overlay (if campaign call)
  "You are calling about our spring promotion. Key offer: 20% off..."

Layer 3: Lead data injection (always for outbound)
  "You are speaking with John Smith, VP of Engineering at TechCo.
   Previous interactions: Called on 2026-03-20, discussed pricing, expressed interest.
   Notes: Prefers morning calls. Budget decision in Q2."
```

The `prompt_builder` module assembles these layers. It queries the lead's call history (last 5 calls with summaries) and formats it into the context.

### New API Endpoints

- `POST /api/leads/{id}/call` — Initiate outbound call
  - Body: `{ assistant_id?: int, campaign_id?: int, phone_number_id?: int }`
  - Returns: `{ call_id: str, call_log_id: int }`
  - Creates a `CallLog` record with status `queued`, direction `outbound`
- `POST /twilio-outbound-webhook` — TwiML for outbound calls
  - Query param: `call_id`
  - Returns TwiML connecting to `/ws/outbound/{call_id}`
- `WS /ws/outbound/{call_id}` — Pipecat pipeline WebSocket for outbound calls

### New Files

- `dashboard/outbound.py` — Twilio REST call initiation, outbound webhook handler, outbound WebSocket handler
- `dashboard/prompt_builder.py` — Prompt assembly from assistant + campaign + lead data

## 2. Browser Call Monitoring

### Architecture

When a call is active (inbound or outbound), the dashboard can connect to a monitoring WebSocket that provides real-time audio and transcript data.

```
Lead's Phone <--Twilio Media Stream--> Pipecat Pipeline
                                          |
                                    [AudioTapProcessor]
                                          |
                                    Monitor WebSocket --> Browser
                                          |                 |
                                    (audio out,         (Web Audio API,
                                     transcripts,        transcript display,
                                     agent state)        control buttons)
```

### AudioTapProcessor

A custom `FrameProcessor` inserted into the Pipecat pipeline that:
- Copies all `OutputAudioRawFrame` (agent voice) and `InputAudioRawFrame` (lead voice) to a side-channel
- Forwards `TranscriptionFrame` and `LLMFullResponseEndFrame` events for live transcript
- Accepts control frames from the monitor WebSocket (whisper, takeover, end)
- Does NOT modify the main pipeline flow — it's a passive tap with control injection

### Monitor Controls

**Listen (default):** Browser receives mixed audio (agent + lead) via WebSocket. Played through Web Audio API. User is a silent observer.

**Whisper:** User sends text or audio from the browser. The tap processor injects it as a `developer` role message into the LLM context: `"[Coach]: {message}"`. The agent receives the guidance but the lead doesn't hear it. The agent's next response incorporates the coaching.

**Takeover:** 
1. Browser sends `{ type: "takeover" }` to monitor WebSocket
2. Tap processor mutes the AI pipeline (stops pushing LLM/TTS frames to Twilio output)
3. Browser captures microphone audio via `getUserMedia()`, encodes to mulaw 8kHz, sends as binary frames to monitor WebSocket
4. Tap processor receives browser audio frames and injects them into the pipeline's output transport (replacing AI audio)
5. User speaks directly to the lead through this bridge
6. A "Return to AI" button sends `{ type: "release" }` — tap processor unmutes the pipeline and stops forwarding browser audio

**End Call:**
Sends a hangup signal that pushes an `EndFrame` through the pipeline, gracefully terminating the call.

### New API Endpoints

- `WS /ws/monitor/{call_id}` — Monitoring WebSocket
  - Server sends: `{ type: "audio", data: base64 }`, `{ type: "transcript", role: "user"|"assistant", text: str }`, `{ type: "state", status: str }`
  - Client sends: `{ type: "whisper", text: str }`, `{ type: "takeover" }`, `{ type: "release" }`, `{ type: "hangup" }`
- `POST /api/calls/{id}/hangup` — HTTP fallback to end a call

### New Files

- `dashboard/monitor.py` — `AudioTapProcessor`, monitor WebSocket handler, control message routing

### Frontend: Call Monitor Panel

A modal/overlay panel that appears when a call is active:
- **Header:** Lead name, phone number, call duration timer, status badge
- **Audio indicator:** Visual waveform or level meter showing audio activity
- **Live transcript:** Scrolling transcript with speaker labels (Agent / Lead)
- **Controls bar:** Listen (default) | Whisper (text input + send) | Takeover (toggle) | End Call (red button)
- **Whisper input:** Text field that sends coaching messages to the agent

The panel is reused in both the contacts table (slide-out) and the full lead detail page.

## 3. Campaign Execution Engine

### Redis Queue Architecture

```
Campaign Activated (status → "active")
  → POST /api/campaigns/{id}/start
  → Backend loads campaign leads into Redis:
      campaign:{id}:queue (LIST of lead_ids)
      campaign:{id}:status (HASH: state, started_at, calls_made, etc.)
  → Campaign Worker picks up work
```

### Worker Process (`worker.py`)

A standalone Python process that runs as a separate Railway service:

1. **Poll loop:** Every 2 seconds, check Redis for active campaigns
2. **Constraint checks per campaign:**
   - Is current time within `call_window_start` — `call_window_end` (in campaign timezone)?
   - Is `calls_made_today` < `max_calls_per_day`?
   - Is `active_calls` < `max_concurrent_calls`?
3. **Dequeue lead:** `RPOPLPUSH campaign:{id}:queue campaign:{id}:processing`
4. **Initiate call:** HTTP request to dashboard API `POST /api/leads/{lead_id}/call` with `campaign_id`
5. **Track result:** On call completion webhook/callback:
   - Update `campaign_leads` record: status, outcome, duration, attempts
   - Update campaign stats: `calls_made`, `calls_answered`, `calls_converted`, `calls_failed`
   - If failed and `attempts < retry_attempts`: re-queue with delay (`retry_delay_minutes`)
   - Remove from `campaign:{id}:processing`
6. **Campaign completion:** When queue is empty and no processing items, mark campaign `completed`

### Call Result Tracking

The outbound call handler (in the dashboard service) sends call results back to Redis when a call ends:

```
Redis PUBLISH channel: campaign_call_results
Message: { campaign_id, lead_id, call_log_id, status, outcome, duration }
```

The worker subscribes to this channel and processes results.

### Worker Health

- Worker writes heartbeat to `worker:heartbeat` Redis key (TTL 10s)
- Dashboard `/api/status` endpoint checks heartbeat to show worker health
- If heartbeat expires, dashboard shows "Worker Offline" warning

### Graceful Shutdown

- On SIGTERM: worker stops picking up new leads
- Waits for `active_calls` to reach 0 (up to 10-minute timeout)
- Cleans up: moves any `processing` items back to `queue`

### Campaign Controls (API)

- `POST /api/campaigns/{id}/start` — Load leads into Redis queue, set status to `active`
- `POST /api/campaigns/{id}/pause` — Set campaign status to `paused` (worker skips paused campaigns)
- `POST /api/campaigns/{id}/resume` — Set status back to `active`
- `POST /api/campaigns/{id}/stop` — Drain queue, mark `completed`
- `GET /api/campaigns/{id}/progress` — Real-time stats from Redis (queue length, active calls, results)

### New Files

- `dashboard/worker.py` — Campaign worker process (entry point for worker service)
- `dashboard/queue.py` — Redis queue operations: enqueue_campaign, dequeue_lead, record_result, get_progress, campaign lifecycle
- `Dockerfile.worker` — Docker image for the worker service

## 4. Lead Detail Views

### Slide-Out Panel

Triggered by clicking a lead row in the contacts table. A right-side panel (400px wide) slides in over the table.

**Contents:**
- **Header:** Full name, status badge, score, edit button
- **Contact info:** Phone (clickable → call), email, company, title
- **Tags:** Displayed as chips
- **Quick stats:** Total calls, last contacted date, source
- **Recent calls:** Last 5 calls — date, status, duration, sentiment, outcome (each expandable to show summary)
- **"Call Lead" button:** Primary action — initiates outbound call, opens monitor panel
- **"View Full Profile" link:** Navigates to full detail page

**Behavior:** Clicking outside the panel or pressing Escape closes it. Clicking a different lead row switches the panel content.

### Full Detail Page

Accessible via hash route `#lead/{id}` or from the slide-out panel link. A new page in the existing SPA.

**Layout:**
```
+------------------------------------------+
| < Back to Contacts    [Call Lead] [Edit]  |
+------------------------------------------+
| Profile Header                            |
| Name, Company, Title, Status, Score       |
| Phone | Email | Source | Tags             |
+-------------------+-----------------------+
| Call History       | Activity Timeline     |
| (table with all    | (chronological feed   |
|  calls, expandable |  of all interactions: |
|  transcript view,  |  calls, status        |
|  recording player) |  changes, campaign    |
|                    |  enrollments, notes)  |
+-------------------+-----------------------+
| Notes Section                             |
| (add/edit notes with timestamps)          |
+-------------------+-----------------------+
| Campaign Memberships                      |
| (list of campaigns this lead belongs to)  |
+------------------------------------------+
| [Active Call Monitor - shown when live]   |
+------------------------------------------+
```

**Call history table columns:** Date, Assistant, Direction, Duration, Status, Sentiment, Outcome, Actions (expand transcript, play recording)

**Activity timeline events:**
- Call completed/failed (with summary snippet)
- Status changed (e.g., "new → contacted")
- Added to campaign
- Note added
- Lead created / imported

### Frontend Implementation

All in `index.html` — follows the existing SPA pattern:
- New page div: `#p-lead-detail`
- New `go('lead-detail', id)` route handler
- Slide-out panel: new div appended to `#p-leads` page
- Reusable call monitor component embedded in both views

## 5. Deployment: Two-Service Railway

### Service 1: Dashboard (existing, updated)

- **Dockerfile:** `Dockerfile.dashboard` (existing, add `twilio` Python package)
- **Process:** FastAPI app serving dashboard + all API endpoints + WebSocket handlers
- **Env vars:** All provider keys, DATABASE_URL, REDIS_URL, WORKER_SHARED_SECRET
- **railway.toml:** Existing config, no changes needed

### Service 2: Campaign Worker (new)

- **Dockerfile:** `Dockerfile.worker`
  ```dockerfile
  FROM python:3.11-slim
  WORKDIR /app
  COPY dashboard/requirements.txt /app/dashboard/requirements.txt
  RUN pip install --no-cache-dir -r dashboard/requirements.txt
  COPY dashboard/ /app/dashboard/
  CMD ["python", "dashboard/worker.py"]
  ```
- **Process:** Long-running Python process polling Redis
- **Env vars:** DATABASE_URL, REDIS_URL, DASHBOARD_URL (internal Railway URL), WORKER_SHARED_SECRET
- **Railway config:** Separate service in same Railway project, linked to same Postgres + Redis

### Shared Secret

Worker authenticates to dashboard API using a shared secret header (`X-Worker-Secret`). The dashboard validates this on internal endpoints (like `POST /api/leads/{id}/call` when called by the worker).

### Requirements Updates

Add to `dashboard/requirements.txt`:
```
twilio>=9.0.0
```

The Twilio Python SDK is needed for REST API calls to initiate outbound calls.

## Error Handling

### Outbound Call Failures
- Twilio REST API failure (bad number, insufficient funds): Log error, mark CallLog as `failed`, notify dashboard via WebSocket
- Lead doesn't answer: Twilio timeout (configurable, default 30s), mark as `no-answer`, trigger retry logic if in campaign
- Pipeline crash: Catch exception, mark call `failed`, push error to monitor WebSocket, clean up resources

### Campaign Worker Failures
- Worker crash: Redis queue preserves state. On restart, move `processing` items back to `queue`
- Dashboard API unreachable: Exponential backoff retry (3 attempts), then skip lead and re-queue
- Redis connection lost: Worker enters reconnection loop with backoff, pauses all campaign processing

### Monitor Connection Failures
- Browser WebSocket disconnects: Call continues unmonitored. Reconnecting picks up current state.
- Audio tap processor error: Fail silently — monitoring degrades but call continues unaffected

## Data Flow Summary

```
                    ┌─────────────┐
                    │   Browser   │
                    │  Dashboard  │
                    └──────┬──────┘
                           │
              ┌────────────┼────────────┐
              │            │            │
         Call Lead    Monitor WS    Campaign UI
         (HTTP)      (WebSocket)    (HTTP)
              │            │            │
              ▼            ▼            ▼
        ┌──────────────────────────────────┐
        │         FastAPI Dashboard         │
        │  (outbound.py, monitor.py, app.py)│
        └──────┬───────────┬───────────────┘
               │           │
          Twilio REST   Pipecat Pipeline
          (initiate)    (audio/AI processing)
               │           │
               ▼           │
        ┌──────────┐       │
        │  Twilio   │◄──────┘
        │  (PSTN)   │  Media Stream WS
        └──────────┘

        ┌──────────────────────────────────┐
        │       Campaign Worker             │
        │  (worker.py — separate service)   │
        └──────┬───────────┬───────────────┘
               │           │
          Redis Queue   Dashboard API
          (job state)   (initiate calls)
```

## Files Summary

### New Files
| File | Purpose |
|------|---------|
| `dashboard/outbound.py` | Twilio REST call initiation, outbound webhook, outbound WebSocket handler |
| `dashboard/prompt_builder.py` | Three-layer prompt assembly (assistant + campaign + lead) |
| `dashboard/monitor.py` | AudioTapProcessor, monitor WebSocket, control routing |
| `dashboard/queue.py` | Redis queue operations for campaigns |
| `dashboard/worker.py` | Campaign worker process (separate service entry point) |
| `Dockerfile.worker` | Docker image for campaign worker service |

### Modified Files
| File | Changes |
|------|---------|
| `dashboard/app.py` | Register outbound/monitor routes, add campaign start/pause/stop endpoints, add call hangup endpoint |
| `dashboard/agent.py` | Refactor to accept config params (for outbound reuse), add audio tap hook point |
| `dashboard/models.py` | No schema changes needed — existing models cover all fields |
| `dashboard/requirements.txt` | Add `twilio>=9.0.0` |
| `dashboard/templates/index.html` | Lead slide-out panel, lead detail page, call monitor panel, campaign execution controls |
| `Dockerfile.dashboard` | Add twilio package |
