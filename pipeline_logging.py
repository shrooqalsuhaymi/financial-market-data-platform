import json
import logging
import sys

from contextlib import contextmanager
from contextvars import ContextVar
from datetime import datetime, timezone
from uuid import uuid4


log_context = ContextVar(
    "log_context",
    default=None
)


class JsonFormatter(logging.Formatter):

    def format(self, record):

        payload = {
            "timestamp": datetime.fromtimestamp(
                record.created,
                timezone.utc
            ).isoformat(timespec="milliseconds"),

            "level": record.levelname,
            "logger": record.name,
            "event": getattr(record, "event_name", "log_message")
        }

        context = log_context.get()

        if context:
            payload.update(context)

        fields = getattr(record, "event_fields", None)

        if fields:
            payload["details"] = fields

        if not hasattr(record, "event_name"):
            payload["message"] = record.getMessage()

        return json.dumps(
            payload,
            ensure_ascii=False,
            default=str
        )


def configure_logging(stream=None):

    handler = logging.StreamHandler(
        sys.stdout if stream is None else stream
    )

    handler.setFormatter(JsonFormatter())

    for logger_name in ("market_pipeline", "extract"):

        logger = logging.getLogger(logger_name)

        logger.handlers.clear()
        logger.addHandler(handler)

        logger.setLevel(logging.INFO)
        logger.propagate = False


@contextmanager
def run_context(mode, source, product):

    run_id = str(uuid4())

    token = log_context.set(
        {
            "run_id": run_id,
            "mode": mode,
            "source": source,
            "product_id": product
        }
    )

    try:
        yield run_id

    finally:
        log_context.reset(token)


def log_event(
    logger, event, level=logging.INFO, **fields
):

    logger.log(
        level,
        event,
        extra={
            "event_name": event,
            "event_fields": fields
        }
    )