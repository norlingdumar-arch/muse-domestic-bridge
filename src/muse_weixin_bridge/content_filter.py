# SPDX-License-Identifier: Apache-2.0
"""Hot-reloading local outbound content filter for WeChat delivery."""
from __future__ import annotations

import logging
from pathlib import Path
import re
import threading

LOG = logging.getLogger(__name__)

DEFAULT_FILTER_NOTICE = "命中规则，无法显示"
MAX_WORDLIST_BYTES = 2 * 1024 * 1024


class OutboundContentFilter:
    """Matches outgoing text against an external line-based keyword/regex file.

    File format (UTF-8):
    - Blank lines and lines starting with '#' are ignored.
    - Lines starting with 're:' (case-insensitive) are compiled as regexes.
    - All other lines are matched as case-insensitive substrings.

    Never logs message text or matched keywords.
    """

    def __init__(self, path: Path | None, notice: str = DEFAULT_FILTER_NOTICE):
        self.path = Path(path) if path is not None else None
        self.notice = notice.strip() if isinstance(notice, str) and notice.strip() else DEFAULT_FILTER_NOTICE
        self._lock = threading.Lock()
        self._signature: tuple[int, int] | None = None
        self._exists = False
        self._keyword_count = 0
        self._keyword_re: re.Pattern[str] | None = None
        self._regexes: tuple[re.Pattern[str], ...] = ()
        self._invalid_count = 0

    def reload(self, *, force: bool = False) -> tuple[int, int]:
        with self._lock:
            return self._reload_locked(force=force)

    def _clear_locked(self, *, exists: bool) -> tuple[int, int]:
        self._exists = exists
        self._signature = None
        self._keyword_count = 0
        self._keyword_re = None
        self._regexes = ()
        self._invalid_count = 0
        return (0, 0)

    def _reload_locked(self, *, force: bool = False) -> tuple[int, int]:
        if self.path is None:
            return self._clear_locked(exists=False)
        try:
            st = self.path.stat()
        except OSError:
            return self._clear_locked(exists=False)
        if not self.path.is_file() or st.st_size > MAX_WORDLIST_BYTES:
            LOG.warning("filter_wordlist_rejected")
            return self._clear_locked(exists=False)
        sig = (st.st_mtime_ns, st.st_size)
        if not force and self._exists and self._signature == sig:
            return (self._keyword_count, len(self._regexes))
        try:
            raw = self.path.read_text(encoding="utf-8")
        except (OSError, UnicodeDecodeError):
            LOG.warning("filter_wordlist_read_failed")
            return (self._keyword_count, len(self._regexes))

        keywords: list[str] = []
        seen_kw: set[str] = set()
        regexes: list[re.Pattern[str]] = []
        invalid = 0

        for lineno, line in enumerate(raw.splitlines(), 1):
            entry = line.strip()
            if not entry or entry.startswith("#"):
                continue
            if len(entry) >= 3 and entry[:3].lower() == "re:":
                pattern = entry[3:].strip()
                if not pattern:
                    continue
                try:
                    regexes.append(re.compile(pattern, re.IGNORECASE))
                except re.error:
                    invalid += 1
                    LOG.warning("filter_invalid_regex line=%d", lineno)
            else:
                key = entry.casefold()
                if key not in seen_kw:
                    seen_kw.add(key)
                    keywords.append(entry)

        keyword_re = None
        if keywords:
            # Sort longest-first for deterministic alternation.
            ordered = sorted(keywords, key=len, reverse=True)
            keyword_re = re.compile("|".join(re.escape(word) for word in ordered), re.IGNORECASE)

        self._exists = True
        self._signature = sig
        self._keyword_count = len(keywords)
        self._keyword_re = keyword_re
        self._regexes = tuple(regexes)
        self._invalid_count = invalid
        LOG.info("filter_wordlist_loaded keywords=%d regexes=%d invalid=%d",
                 self._keyword_count, len(self._regexes), invalid)
        return (self._keyword_count, len(self._regexes))

    def matches(self, text: str) -> bool:
        if not isinstance(text, str) or not text:
            return False
        with self._lock:
            self._reload_locked(force=False)
            keyword_re = self._keyword_re
            regexes = self._regexes
        if keyword_re is not None and keyword_re.search(text) is not None:
            return True
        for pattern in regexes:
            if pattern.search(text) is not None:
                return True
        return False

    def stats(self) -> dict[str, int | bool]:
        with self._lock:
            self._reload_locked(force=False)
            return {
                "exists": self._exists,
                "keywords": self._keyword_count,
                "regexes": len(self._regexes),
                "total": self._keyword_count + len(self._regexes),
                "invalid": self._invalid_count,
            }
