"""One immutable revision shared by registration, the website and the Flutter bundle."""
import json
from pathlib import Path
from fastapi import APIRouter, Request

LEGAL_VERSION = '2026-11-12.1'
WEBSITE = Path(__file__).resolve().parents[1] / 'website'


def documents():
    return json.loads((WEBSITE / 'legal' / f'{LEGAL_VERSION}.json').read_text(encoding='utf-8'))


router = APIRouter(tags=['legal'])


@router.get('/legal')
async def legal_metadata(request: Request):
    base = request.app.state.settings.public_url.rstrip('/')
    return {'termsVersion': LEGAL_VERSION, 'privacyNoticeVersion': LEGAL_VERSION,
            'termsUrl': base + '/terms/', 'privacyUrl': base + '/privacy/', 'imprintUrl': base + '/imprint/'}
