# SPDX-License-Identifier: Apache-2.0
"""WeChat-friendly Markdown cleanup and smart message chunking."""
from __future__ import annotations

import re

_FENCE_RE = re.compile(r"```([A-Za-z0-9_+-]*)[ \t]*\n(.*?)```", re.DOTALL)
_INLINE_CODE_RE = re.compile(r"`([^`\n]+)`")
_HEADING_RE = re.compile(r"^[ \t]{0,3}#{1,6}[ \t]+(.+?)[ \t]*#*[ \t]*$", re.MULTILINE)
_HR_RE = re.compile(r"^[ \t]*([-*_])(?:[ \t]*\1){2,}[ \t]*$", re.MULTILINE)
_LINK_RE = re.compile(r"\[([^\]]+)\]\((https?://[^)\s]+)\)")
_BOLD_STAR_RE = re.compile(r"\*\*(?=\S)(.+?)(?<=\S)\*\*")
_BOLD_UNDER_RE = re.compile(r"(?<!\w)__(?=\S)(.+?)(?<=\S)__(?!\w)")
_STRIKE_RE = re.compile(r"~~(?=\S)(.+?)(?<=\S)~~")
_QUOTE_RE = re.compile(r"^[ \t]*>[ \t]?", re.MULTILINE)
_BULLET_RE = re.compile(r"^([ \t]*)[*-][ \t]+", re.MULTILINE)
_TABLE_SEP_RE = re.compile(r"^[ \t]*\|?(?:[ \t]*:?-{2,}:?[ \t]*\|)+[ \t]*:?-{2,}:?[ \t]*\|?[ \t]*$", re.MULTILINE)


def _clean_table_line(line: str) -> str:
    stripped = line.strip()
    if stripped.startswith("|") and stripped.endswith("|") and stripped.count("|") >= 2:
        cells = [cell.strip() for cell in stripped[1:-1].split("|")]
        return " | ".join(cells)
    return line


def format_for_weixin(text: str) -> str:
    """Convert common Markdown syntax into clean plain text readable in WeChat.

    Preserves code blocks and URLs verbatim; never drops substantive content.
    """
    if not isinstance(text, str) or not text:
        return text
    original = text

    code_blocks: list[str] = []

    def _stash_fence(match: re.Match[str]) -> str:
        lang = match.group(1).strip()
        body = match.group(2).rstrip("\n")
        header = f"── 代码 ({lang}) ──" if lang else "── 代码 ──"
        rendered = f"{header}\n{body}\n────────"
        idx = len(code_blocks)
        code_blocks.append(rendered)
        return f"\x00CODEBLOCK{idx}\x00"

    text = _FENCE_RE.sub(_stash_fence, text)

    inline_codes: list[str] = []

    def _stash_inline(match: re.Match[str]) -> str:
        idx = len(inline_codes)
        inline_codes.append(match.group(1))
        return f"\x00INLINECODE{idx}\x00"

    text = _INLINE_CODE_RE.sub(_stash_inline, text)

    text = _TABLE_SEP_RE.sub("", text)
    text = "\n".join(_clean_table_line(line) for line in text.splitlines())
    text = _HEADING_RE.sub(r"【\1】", text)
    text = _HR_RE.sub("────────", text)
    text = _LINK_RE.sub(r"\1 (\2)", text)
    text = _BOLD_STAR_RE.sub(r"\1", text)
    text = _BOLD_UNDER_RE.sub(r"\1", text)
    text = _STRIKE_RE.sub(r"\1", text)
    text = _QUOTE_RE.sub("│ ", text)
    text = _BULLET_RE.sub(r"\1• ", text)

    for idx, code in enumerate(inline_codes):
        text = text.replace(f"\x00INLINECODE{idx}\x00", code)
    for idx, block in enumerate(code_blocks):
        text = text.replace(f"\x00CODEBLOCK{idx}\x00", block)

    text = re.sub(r"[ \t]+\n", "\n", text)
    text = re.sub(r"\n{3,}", "\n\n", text)
    text = text.strip()
    return text if text else original


def _find_split(text: str, limit: int) -> int:
    half = limit // 2
    para = text.rfind("\n\n", half, limit)
    if para >= half:
        return para + 2
    line = text.rfind("\n", half, limit)
    if line >= half:
        return line + 1
    for punct in ("。", "！", "？", "；", ". ", "! ", "? "):
        pos = text.rfind(punct, half, limit)
        if pos >= half:
            return pos + len(punct)
    return limit


def split_weixin_text(text: str, limit: int) -> list[str]:
    """Split long text on natural boundaries and number multi-part messages."""
    if not text:
        return []
    if len(text) <= limit:
        return [text]
    # Reserve room for pagination header like "[12/12]\n" (up to 10 chars).
    reserve = 10 if limit > 40 else 0
    body_limit = max(1, limit - reserve)
    pieces: list[str] = []
    remaining = text
    while len(remaining) > body_limit:
        end = _find_split(remaining, body_limit)
        chunk = remaining[:end].rstrip("\n")
        if chunk:
            pieces.append(chunk)
        remaining = remaining[end:].lstrip("\n")
    if remaining:
        pieces.append(remaining)
    if len(pieces) <= 1 or reserve == 0:
        return pieces or [text[:limit]]
    total = len(pieces)
    return [f"[{idx}/{total}]\n{piece}" for idx, piece in enumerate(pieces, 1)]
