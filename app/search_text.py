"""Plain-text extraction for page content search (query layer Phase 1).

``search_text`` is the stripped plain text of a page's Markdown, stored on
the ``pages`` row at persist time so Postgres full-text search can match
page content. The stripping mirrors the regex approach in
``app.api.routes.exports._markdown_to_text`` (images and links reduced to
their text, code fences removed, Markdown punctuation stripped), kept as
its own function here so both the persistence worker and the one-off
backfill script use exactly the same text.

The 200,000 character cap exists because a ``tsvector`` value has a size
ceiling near 1 MB and the largest live page is 782,146 bytes of Markdown.
The cap is applied to the stripped text, so only the largest pages are
affected (the average live page is about 12 KB).
"""

from __future__ import annotations

import re

# Maximum characters of stripped text stored and indexed per page.
SEARCH_TEXT_MAX_CHARS = 200_000


def markdown_to_search_text(markdown: str | None) -> str:
    """Strip Markdown to plain searchable text, capped at SEARCH_TEXT_MAX_CHARS.

    NUL bytes are stripped: Postgres rejects 0x00 in a UTF8 text column,
    and a crawled file URL (an image, a PDF) can carry binary bytes into
    the stored text. The caller decides whether a binary-looking page is
    skipped; this function only guarantees the result is storable.
    """
    if not markdown:
        return ""
    text = markdown.replace("\x00", "")
    text = re.sub(r"!\[[^\]]*\]\([^)]*\)", "", text)
    text = re.sub(r"\[([^\]]+)\]\([^)]*\)", r"\1", text)
    text = re.sub(r"```(?:[^\n]*)\n?", "", text)
    text = re.sub(r"[*_`>#-]", "", text)
    return text[:SEARCH_TEXT_MAX_CHARS]
