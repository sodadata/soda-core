from __future__ import annotations

import logging
from functools import wraps
from typing import Optional

from opentelemetry.context import Context
from opentelemetry.trace.span import Span
from opentelemetry.trace.status import Status, StatusCode
from soda_core.cli.exit_codes import OK_CODES, ExitCode
from soda_core.common.logging_constants import soda_logger
from soda_core.telemetry.soda_telemetry import SodaTelemetry, current_soda_span

logger: logging.Logger = soda_logger


def soda_trace(fn: callable):
    def _after_exec(span: Span, error: Optional[BaseException] = None):
        if error:
            code = getattr(error, "code", None)
            try:
                if ExitCode(code) in OK_CODES:
                    span.set_status(Status(StatusCode.OK))
                else:
                    span.set_status(Status(StatusCode.ERROR, str(code)))
            except (ValueError, TypeError):
                # The type only: exception messages name files, datasets and hosts.
                span.set_status(Status(StatusCode.ERROR, type(error).__name__))
        else:
            span.set_status(Status(StatusCode.OK))

    @wraps(fn)
    def wrapper(*original_args, **original_kwargs):
        # One span per command: an API that the CLI or another API calls adds to the open span.
        if current_soda_span.get() is not None:
            return fn(*original_args, **original_kwargs)
        telemetry = SodaTelemetry()
        # Opted out: no span at all.
        if not telemetry.enabled:
            return fn(*original_args, **original_kwargs)
        return _traced(telemetry, *original_args, **original_kwargs)

    def _traced(telemetry: SodaTelemetry, *original_args, **original_kwargs):
        # Not made OpenTelemetry's current span: spans the caller's own tracing opens meanwhile keep their own parent.
        span = telemetry.tracer.start_span(
            f"{fn.__module__}.{fn.__name__}",
            # A fresh root, so a caller's own span never becomes the parent of a span sent to Soda.
            context=Context(),
        )
        token = current_soda_span.set(span)
        try:
            result = fn(*original_args, **original_kwargs)
            _after_exec(span)
            return result
        except BaseException as e:
            # Catch base exception to deal with system exit codes as well. Only the status is recorded: OTel would
            # otherwise send the exception message and stack trace.
            _after_exec(span, e)
            raise e
        finally:
            current_soda_span.reset(token)
            span.end()

    return wrapper
