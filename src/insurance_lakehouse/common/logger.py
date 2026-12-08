import logging
import time
import uuid
from contextlib import contextmanager
from contextvars import ContextVar, Token
from datetime import datetime
from typing import Any, Iterator
from zoneinfo import ZoneInfo


_layer: ContextVar[str] = ContextVar("insurance_log_layer", default="-")
_source: ContextVar[str] = ContextVar("insurance_log_source", default="-")
_environment: ContextVar[str] = ContextVar("insurance_log_environment", default="-")
_run_id: ContextVar[str] = ContextVar("insurance_log_run_id", default="-")


class ISTFormatter(logging.Formatter):
    """Format log timestamps in India Standard Time for Databricks job output."""

    def formatTime(self, record: logging.LogRecord, datefmt: str | None = None) -> str:
        moment = datetime.fromtimestamp(record.created, tz=ZoneInfo("Asia/Kolkata"))
        return moment.strftime(datefmt or "%Y-%m-%d %H:%M:%S")


class ContextFilter(logging.Filter):
    """Attach the active pipeline layer and source to every log record."""

    def filter(self, record: logging.LogRecord) -> bool:
        if not getattr(record, "layer", None):
            record.layer = _layer.get()
        if not getattr(record, "source", None):
            record.source = _source.get()
        return True


def get_logger(name: str) -> logging.Logger:
    """Return the shared lakehouse logger. One formatter is used for every module."""

    logger = logging.getLogger(name)
    logger.setLevel(logging.INFO)
    logger.propagate = False

    if not any(isinstance(item, ContextFilter) for item in logger.filters):
        logger.addFilter(ContextFilter())

    if not logger.handlers:
        handler = logging.StreamHandler()
        handler.setFormatter(
            ISTFormatter(
                "%(asctime)s | %(levelname)s | %(layer)s | %(source)s | %(message)s",
                datefmt="%Y-%m-%d %H:%M:%S",
            )
        )
        handler.addFilter(ContextFilter())
        logger.addHandler(handler)

    return logger


def new_run_id() -> str:
    return uuid.uuid4().hex[:12]


def current_run_id() -> str:
    return _run_id.get()


def current_environment() -> str:
    return _environment.get()


def bind_log_context(
    *,
    layer: str | None = None,
    source: str | None = None,
    environment: str | None = None,
    run_id: str | None = None,
) -> list[tuple[ContextVar[str], Token[str]]]:
    tokens: list[tuple[ContextVar[str], Token[str]]] = []
    if layer is not None:
        tokens.append((_layer, _layer.set(layer)))
    if source is not None:
        tokens.append((_source, _source.set(source)))
    if environment is not None:
        tokens.append((_environment, _environment.set(str(environment).upper())))
    if run_id is not None:
        tokens.append((_run_id, _run_id.set(run_id)))
    return tokens


def reset_log_context(tokens: list[tuple[ContextVar[str], Token[str]]]) -> None:
    for variable, token in reversed(tokens):
        variable.reset(token)


@contextmanager
def log_context(
    *,
    layer: str | None = None,
    source: str | None = None,
    environment: str | None = None,
    run_id: str | None = None,
) -> Iterator[None]:
    tokens = bind_log_context(
        layer=layer,
        source=source,
        environment=environment,
        run_id=run_id,
    )
    try:
        yield
    finally:
        reset_log_context(tokens)


def log_block(lines: list[str], *, layer: str | None = None, source: str | None = None) -> None:
    """Write a multi-line summary through the shared formatter."""

    logger = get_logger("insurance_lakehouse")
    extra = {}
    if layer is not None:
        extra["layer"] = layer
    if source is not None:
        extra["source"] = source
    for line in lines:
        logger.info(line, extra=extra or None)


def log_pipeline_banner(*, pipeline: str, environment: str, run_id: str | None = None) -> None:
    resolved_run = run_id or current_run_id()
    started = datetime.now(ZoneInfo("Asia/Kolkata")).strftime("%Y-%m-%d %H:%M:%S")
    log_block(
        [
            "=" * 60,
            "INSURANCE LAKEHOUSE PIPELINE STARTED",
            f"Environment: {str(environment).upper()}",
            f"Pipeline: {pipeline}",
            f"Run ID: {resolved_run}",
            f"Started At: {started}",
            "=" * 60,
        ],
        layer="APP",
        source=pipeline,
    )


def log_pipeline_summary(
    *,
    pipeline: str,
    status: str,
    duration_seconds: float,
    details: list[str] | None = None,
) -> None:
    lines = [
        "=" * 60,
        "PIPELINE EXECUTION SUMMARY",
        "=" * 60,
        f"Pipeline: {pipeline}",
        *(details or []),
        f"Total Duration: {duration_seconds:.2f} seconds",
        f"Final Status: {status}",
        "=" * 60,
    ]
    log_block(lines, layer="APP", source=pipeline)


class StageClock:
    """Measure a stage without performing any Spark work."""

    def __init__(self) -> None:
        self.started = time.perf_counter()

    @property
    def elapsed(self) -> float:
        return round(time.perf_counter() - self.started, 2)


def stream_batch_metrics(query: Any) -> dict[str, Any]:
    """
    Read counters Spark already stored on the streaming query.

    This does not start a new Spark action. Delta sinks often omit
    numOutputRows, and that absence is reported as None.
    """

    progress = list(getattr(query, "recentProgress", None) or [])
    if not progress:
        last = getattr(query, "lastProgress", None)
        if last:
            progress = [last]

    input_rows = 0
    output_rows = 0
    output_known = False
    batches = 0
    partitions: set[str] = set()

    for item in progress:
        if not item:
            continue
        batches += 1
        input_rows += int(item.get("numInputRows") or 0)
        sink = item.get("sink") or {}
        produced = sink.get("numOutputRows")
        if isinstance(produced, (int, float)) and produced >= 0:
            output_known = True
            output_rows += int(produced)
        for source in item.get("sources") or []:
            end_offset = source.get("endOffset")
            if isinstance(end_offset, dict):
                for parts in end_offset.values():
                    if isinstance(parts, dict):
                        partitions.update(str(part) for part in parts)

    return {
        "batches": batches,
        "input_rows": input_rows if progress else None,
        "output_rows": output_rows if output_known else None,
        "partitions": sorted(partitions),
    }


def log_stream_result(
    query: Any,
    *,
    layer: str,
    source: str,
    target: str,
    checkpoint: str,
    duration_seconds: float,
    origin: str | None = None,
) -> None:
    """Log streaming counters that are already available after the query stops."""

    metrics = stream_batch_metrics(query)
    extra = {"layer": layer, "source": source}
    logger = get_logger("insurance_lakehouse")
    if origin:
        logger.info("Source: %s", origin, extra=extra)
    logger.info("Target: %s", target, extra=extra)
    logger.info("Checkpoint: %s", checkpoint, extra=extra)
    logger.info("Micro-batches: %s", metrics["batches"], extra=extra)
    if metrics["input_rows"] is None:
        logger.info("Input records: not reported by the streaming query", extra=extra)
    else:
        logger.info("Input records: %s", metrics["input_rows"], extra=extra)
    if metrics["output_rows"] is None:
        logger.info("Records written: not reported by the streaming sink", extra=extra)
    else:
        logger.info("Records written: %s", metrics["output_rows"], extra=extra)
    if metrics["partitions"]:
        logger.info("Partitions observed: %s", ",".join(metrics["partitions"]), extra=extra)
    logger.info("Processing completed in %.2f seconds", duration_seconds, extra=extra)
