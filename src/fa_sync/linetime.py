"""The time at the start of a log line, as seconds since 1970."""

from __future__ import annotations

import re
from datetime import datetime, timezone
from typing import NamedTuple

_LOOK_AT = 160  # characters
_WORDS_BEFORE = 3  # such as "[planner-1] [INFO] [1766599402.123]"
_TIME = re.compile(
    r"(?<![\w.-])(?:"
    r"(?P<iso>\d{4}-\d\d-\d\d[T ]\d\d:\d\d:\d\d)(?:[.,](?P<part>\d{1,9}))?"
    r"(?P<zone>Z|[+-]\d\d:?\d\d)?(?![\w:])"
    r"|(?P<epoch>[1-4]\d{9}(?:\.\d{1,9})?|[1-4]\d{12}|[1-4]\d{15}|[1-4]\d{18})(?![\w.])"
    r")"
)


class LineTime(NamedTuple):
    seconds: float  # a time without a zone is given as if it were UTC
    has_zone: bool
    begins: int  # where it stands in the line
    ends: int


def line_time(text: str) -> LineTime | None:
    found = _TIME.search(text[:_LOOK_AT])
    if found is None or len(text[: found.start()].split()) > _WORDS_BEFORE:
        return None
    where = found.span()
    if found["epoch"]:
        whole = len(found["epoch"].split(".")[0])
        return LineTime(float(found["epoch"]) / 10 ** (whole - 10), True, *where)
    try:
        at = datetime.fromisoformat(found["iso"]).replace(tzinfo=timezone.utc).timestamp()
    except ValueError:
        return None
    at += float(f"0.{found['part'] or 0}")
    zone = found["zone"]
    if zone and zone != "Z":
        digits = zone[1:].replace(":", "")
        offset = int(digits[:2]) * 3600 + int(digits[2:]) * 60
        at += offset if zone[0] == "-" else -offset
    return LineTime(at, bool(zone), *where)


def local_to_utc(seconds: float) -> float:
    """The real time of a clock that shows this computer's local time."""
    return datetime.fromtimestamp(seconds, tz=timezone.utc).replace(tzinfo=None).timestamp()


def is_local(last: LineTime, written_at: float) -> bool:
    """Whether times without a zone are local time, not UTC: which is closer to the last write.

    A program in a container usually writes UTC, one on the host usually local time.
    """
    return abs(local_to_utc(last.seconds) - written_at) <= abs(last.seconds - written_at)


def real_time(at: LineTime, local: bool) -> float:
    return local_to_utc(at.seconds) if local and not at.has_zone else at.seconds
