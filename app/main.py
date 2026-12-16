"""ASGI entrypoint: uvicorn app.main:app"""
import logging

from .web import create_app

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
logging.getLogger("httpx").setLevel(logging.WARNING)   # never log request headers/URLs with params
app = create_app()
