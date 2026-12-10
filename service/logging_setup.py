"""Production file logs with daily UTC rotation and at most 30 daily files."""
import logging
from logging.handlers import TimedRotatingFileHandler
from pathlib import Path


def configure_logging():
    import os
    configured = os.getenv('LOG_DIR')
    if not configured:
        return
    directory = Path(configured)
    directory.mkdir(parents=True, exist_ok=True)
    handler = TimedRotatingFileHandler(directory / 'application.log', when='midnight',
        interval=1, backupCount=29, encoding='utf-8', utc=True, delay=True)
    handler.setFormatter(logging.Formatter('%(asctime)s %(levelname)s %(name)s %(message)s'))
    for name in ('dancemusic', 'uvicorn.error'):
        logger = logging.getLogger(name)
        for previous in logger.handlers:
            previous.close()
        logger.handlers = [handler]
        logger.setLevel(logging.INFO)
        logger.propagate = False
