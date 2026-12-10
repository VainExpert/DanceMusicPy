from datetime import date
import pytest
from service.domain import community, normalize, implicit_weight
from helpers.common import iso_year_week, parse_months_spec, is_tag_applicable_for_date, month_range, YearMonth


def test_feedback_sum_is_not_stars():
    assert community(0, 0) == 0.5
    assert community(10, 10) > community(2, 10) > community(-10, 10)
    assert community(-10, 10) > community(-20, 20)
    with pytest.raises(ValueError): community(5, 1)
    assert implicit_weight("song_recognized", 0) > implicit_weight("song_click", 0) > implicit_weight("song_click", 60)


def test_unicode_recording_and_calendar_boundaries():
    assert normalize("  BEYONCE\u0301 / AC.DC  ") == "beyoncé / ac.dc"
    assert normalize("Song (Live)") != normalize("Song")
    assert iso_year_week(date(2021, 1, 1)) == (2020, 53)
    assert parse_months_spec("12-2,5") == [12, 1, 2, 5]
    assert is_tag_applicable_for_date("12-1", date(2027, 1, 1))
    start, end = month_range(YearMonth(2026, 3))
    assert start.utcoffset() != end.utcoffset()


def test_shared_flutter_fixture_validates_against_api_dto():
    import json
    from pathlib import Path
    from service.models import SongDTO
    fixture = json.loads((Path(__file__).resolve().parents[1]/"docs/fixtures/song.json").read_text(encoding="utf-8"))
    assert SongDTO.model_validate(fixture).dances[0].danceId == 3


def test_smtp_verifies_tls_before_credentials_or_recovery_delivery(monkeypatch):
    import ssl
    from service import auth
    from service.config import Settings
    calls = []
    class MailSink:
        def __init__(self, *args, **kwargs): pass
        def __enter__(self): return self
        def __exit__(self, *args): pass
        def starttls(self, *, context):
            assert context.verify_mode == ssl.CERT_REQUIRED and context.check_hostname
            calls.append('verifiedTLS')
        def login(self, *args): calls.append('login')
        def send_message(self, message): calls.append('delivery')
    monkeypatch.setattr(auth.smtplib, 'SMTP', MailSink)
    auth._send(Settings(smtp_host='mail.example.test', smtp_tls=True, smtp_user='fixture', smtp_password='fixture-only'),
               'account@example.test', 'Verify account', 'dancemusic://account?token=fixture')
    assert calls == ['verifiedTLS', 'login', 'delivery']
