"""Canonical ASGI entry point: uvicorn backend:app.

Legacy username/shared-key endpoints are intentionally not registered. Experimental
audio helpers and backend_fixed.py are not imported by this service.
"""
from service.application import create_app

app = create_app()
