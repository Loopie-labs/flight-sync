"""Removes what looks like a password, key or token. It finds the common forms, not every secret."""

from __future__ import annotations

import re

REMOVED = "[removed]"

_ESCAPES = re.compile(r"\x1b(?:\[[0-?]*[ -/]*[@-~]|\][^\x07\x1b]*(?:\x07|\x1b\\)?|.)")
_KEY_BEGINS = re.compile(r"-----BEGIN [A-Z ]*PRIVATE KEY")
_KEY_ENDS = re.compile(r"-----END [A-Z ]*PRIVATE KEY")
_KEY_MAX_LINES = 120  # the longest in use has about 100; without its end the rest of the log stays
_NAMES = (
    r"password|passwd|passphrase|passcode|(?<![a-z])(?:pwd|psk|pass)|secret|token|credential"
    r"|(?:api|access|account|private|shared|signing|encryption)[_-]?key|x-auth"
)
_SETS = r"\s*(?:=>|:=|:\s*(?:str|string|secretstr)\s*=|[:=])\s*"
# In quotes up to the closing one, which can be missing in a cut line. Without quotes up to a space:
# a password may hold any other character.
_VALUE = (
    r"(?:\"(?:\\.|[^\"\\])*\"?|'(?:\\.|[^'\\])*'?|\\+\"[^\"]*\"?|\\+'[^']*'?"
    r"|\[[^\]]*\]?|[^\s\"'\[]\S*)"
)
_PATTERNS = (
    # user:password@host, token@host
    (re.compile(r"(?i)\b(\w{2,20}://)[^\s/\"'<>]{1,400}@"), rf"\1{REMOVED}@"),
    # Its value can have several parts, so all of it goes.
    (
        re.compile(
            r"(?i)\b((?:proxy-)?authorization\\*[\"']?\s*[:=]\s*)(?:\"[^\"]*\"?|'[^']*'?|\S.*)"
        ),
        rf"\1{REMOVED}",
    ),
    (re.compile(r"(?i)\b(bearer\s+)[\w.~+/=-]{8,}"), rf"\1{REMOVED}"),
    (re.compile(r"(?i)\b((?:set-)?cookie[\"']?\s*[:=]\s*)\S.*"), rf"\1{REMOVED}"),
    # Signed web addresses
    (
        re.compile(r"(?i)([?&][\w.-]{0,40}(?:sig|signature|key|auth|session)=)[^\s&\"'#]+"),
        rf"\1{REMOVED}",
    ),
    # password=..., "api_key": "..."
    (
        re.compile(
            rf"(?i)((?:{_NAMES})[\w-]{{0,40}}\\*[\"']?{_SETS})"
            rf"(?!\[removed\]|(?:none|null|true|false)\b){_VALUE}"
        ),
        rf"\1{REMOVED}",
    ),
    (
        re.compile(
            r"(?i)(--?(?:password|passwd|pass|token|secret|api-?key)\s+|\bsshpass\s+-p\s*)(?!-)\S+"
        ),
        rf"\1{REMOVED}",
    ),
    # In words
    (
        re.compile(
            r"(?i)\b(pass(?:word|phrase|code)\s+(?:is\s+|for\s+\S+\s*:\s*))"
            r"(?!(?:not|incorrect|wrong|invalid|missing|required|empty|set|too)\b)\S+"
        ),
        rf"\1{REMOVED}",
    ),
    (re.compile(r"(?i)\b((?:token|secret|key)\s+)(?=[\w.+/=-]*\d)[\w.+/=-]{20,}"), rf"\1{REMOVED}"),
    # Keys that are known by how they start.
    (
        re.compile(
            r"\b(?:AKIA|ASIA)[0-9A-Z]{16}\b|\bgh[pousr]_\w{20,}|\bgithub_pat_\w{20,}"
            r"|\bglpat-[\w-]{16,}|\bsk-[\w-]{16,}|\bxox[abeprs]-[\w-]{10,}|\bAIza[\w-]{30,}"
            r"|\bnpm_\w{20,}|\bhf_\w{20,}|\bf[ai]_\w{20,}|\b[rs]k_(?:live|test)_\w{10,}"
            r"|\bwhsec_\w{16,}|\beyJ[\w-]{5,}\.[\w-]{5,}\.[\w-]*"
        ),
        REMOVED,
    ),
    # A line of a private key that began before the part of the log we have.
    (
        re.compile(r"(?<!\S)(?=\S*[A-Z])(?=\S*[a-z])[A-Za-z0-9+/]{60,}={0,2}(?!\S)"),
        REMOVED,
    ),
)


def remove_secrets(text: str) -> str:
    """One line without terminal colors, which could split a secret, and without likely secrets."""
    text = _ESCAPES.sub("", text)
    for pattern, put in _PATTERNS:
        text = pattern.sub(put, text)
    return text


class Redactor:
    """Cleans the lines of one file in order: a private key spans many lines."""

    def __init__(self) -> None:
        self.removed = 0
        self._key_lines = 0

    def clean(self, line: str) -> str:
        if self._key_lines or _KEY_BEGINS.search(line):
            ended = _KEY_ENDS.search(line) or self._key_lines >= _KEY_MAX_LINES
            self._key_lines = 0 if ended else self._key_lines + 1
            self.removed += 1
            return REMOVED
        plain = _ESCAPES.sub("", line)
        cleaned = remove_secrets(plain)
        self.removed += cleaned != plain
        return cleaned
