import os
import sys
from pathlib import Path

# Ensure dashboard is importable and use SQLite to avoid psycopg2 dependency
os.environ.setdefault("DATABASE_URL", "sqlite:///")
sys.path.insert(0, str(Path(__file__).resolve().parent.parent.parent / "dashboard"))

from unittest.mock import MagicMock, patch

import pytest


def test_build_twiml_response():
    from dashboard.outbound import build_outbound_twiml

    twiml = build_outbound_twiml(host="myapp.up.railway.app", call_id="test-call-123")
    assert "wss://myapp.up.railway.app/ws/outbound/test-call-123" in twiml
    assert "<Connect>" in twiml
    assert "<Stream" in twiml


def test_build_twiml_includes_xml_header():
    from dashboard.outbound import build_outbound_twiml

    twiml = build_outbound_twiml(host="example.com", call_id="abc")
    assert twiml.startswith('<?xml version="1.0"')


@pytest.mark.asyncio
async def test_initiate_outbound_call_creates_call_log():
    from dashboard.outbound import initiate_outbound_call

    mock_db = MagicMock()
    mock_db.query.return_value.filter.return_value.first.return_value = None
    mock_lead = MagicMock()
    mock_lead.id = 1
    mock_lead.phone = "+15551234567"
    mock_lead.first_name = "John"
    mock_lead.last_name = "Smith"
    mock_phone = MagicMock()
    mock_phone.number = "+15559876543"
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
