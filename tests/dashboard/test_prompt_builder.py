from datetime import datetime
from unittest.mock import MagicMock

import pytest


def _make_assistant(system_prompt="You are a sales rep.", greeting="Hello!"):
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


from dashboard.prompt_builder import build_outbound_prompt


class TestBuildOutboundPrompt:
    def test_assistant_only(self):
        result = build_outbound_prompt(
            assistant=_make_assistant(), lead=_make_lead(), campaign=None, recent_calls=[]
        )
        assert "You are a sales rep." in result
        assert "John Smith" in result
        assert "TechCo" in result

    def test_includes_campaign_context(self):
        result = build_outbound_prompt(
            assistant=_make_assistant(),
            lead=_make_lead(),
            campaign=_make_campaign(),
            recent_calls=[],
        )
        assert "Spring promotion" in result
        assert "20% off" in result

    def test_includes_call_history(self):
        calls = [_make_call_log()]
        result = build_outbound_prompt(
            assistant=_make_assistant(), lead=_make_lead(), campaign=None, recent_calls=calls
        )
        assert "Discussed pricing" in result

    def test_includes_lead_notes(self):
        result = build_outbound_prompt(
            assistant=_make_assistant(),
            lead=_make_lead(notes="Budget decision in Q2"),
            campaign=None,
            recent_calls=[],
        )
        assert "Budget decision in Q2" in result

    def test_empty_lead_fields_handled(self):
        result = build_outbound_prompt(
            assistant=_make_assistant(),
            lead=_make_lead(company="", title="", notes="", tags=""),
            campaign=None,
            recent_calls=[],
        )
        assert "John Smith" in result
        assert "None" not in result
