"""Two-stage Markdown chunking for the query layer (Phase 2).

Frozen configuration, approved 25 Dec 2026 and never re-tuned:

- Structure-first, token-bounded, two-stage chunking over MarkItDown
  Markdown. Parse into typed blocks (headings, paragraphs, lists,
  tables, fenced code) and never cut inside an atomic block.
- Stage 1 splits on headings. Stage 2 caps oversized sections with a
  recursive token-counted splitter (paragraph, line, sentence).
- Size 512 tokens max (target 400-512), overlap 50-75 tokens (10-15%)
  only inside sections, minimum chunk floor 100 tokens (merge tiny
  fragments into a neighbour when they fit).
- A heading breadcrumb ("Page title > H1 > H2") is prepended into the
  embedded text of every chunk and carried into every sub-chunk.
  URL, title and heading path are stored as metadata on the chunk.
- Tables split only between rows, repeating the header row and caption.
  Code splits only at blank lines or function boundaries, re-emitting
  the opening fence and language tag. Lists split only between items.

Token counting uses the same approximation as the persistence worker:
about 4 characters per token (``len(text) // 4``). Chunk text is also
capped at 2048 characters, because the embedding service rejects input
over 2048 characters or 512 tokens, and a 512-token chunk can run past
2048 characters.
"""

from __future__ import annotations

import re
from dataclasses import dataclass, field

# Frozen chunking configuration (25 Dec 2026). Do not re-tune.
MAX_TOKENS = 512
TARGET_TOKENS_MIN = 400
OVERLAP_TOKENS = 60
MIN_CHUNK_TOKENS = 100
MAX_CHARS = 2048

# Chunker version stamped on every chunk row. The backfill script skips
# pages already chunked at this version, and a re-crawl replaces chunks
# stamped with an older version.
CHUNKER_VERSION = "phase2-v1"

_HEADING_RE = re.compile(r"^(#{1,6})\s+(.*\S)\s*$")
_FENCE_RE = re.compile(r"^(\s*)(`{3,}|~{3,})(.*)$")
_TABLE_ROW_RE = re.compile(r"^\s*\|.*\|\s*$")
_LIST_ITEM_RE = re.compile(r"^\s*(?:[-*+]|\d+[.)])\s+\S")
_SENTENCE_RE = re.compile(r"(?<=[.!?])\s+")
_FUNCTION_RE = re.compile(
    r"^\s*(?:def |async def |class |function |const .*=>|"
    r"export (?:async )?function |public |private |protected )"
)


@dataclass
class Block:
    """One typed, atomic unit of Markdown. Never split inside a block."""

    kind: str  # heading | paragraph | list | table | code
    text: str
    heading_path: tuple[str, ...] = ()
    start_offset: int = 0
    end_offset: int = 0


@dataclass
class Chunk:
    """One retrievable chunk, ready to embed."""

    index: int
    text: str  # Embedded text: breadcrumb plus body.
    body: str  # Body without the breadcrumb.
    breadcrumb: str
    heading_path: list[str] = field(default_factory=list)
    token_count: int = 0
    char_count: int = 0
    start_offset: int = 0
    end_offset: int = 0


def estimate_tokens(text: str) -> int:
    """Approximate token count, about 4 characters per token."""
    return len(text) // 4


def _breadcrumb(page_title: str, heading_path: tuple[str, ...]) -> str:
    parts = ([page_title] if page_title else []) + list(heading_path)
    return " > ".join(parts)


def parse_blocks(markdown: str) -> list[Block]:
    """Parse Markdown into typed atomic blocks with heading context."""
    lines = markdown.split("\n")
    blocks: list[Block] = []
    heading_stack: list[tuple[int, str]] = []
    offset = 0  # Character offset of the current line in the source.
    i = 0
    n = len(lines)

    def heading_path() -> tuple[str, ...]:
        return tuple(title for _, title in heading_stack)

    while i < n:
        line = lines[i]
        line_start = offset
        offset += len(line) + 1
        stripped = line.strip()

        if not stripped:
            i += 1
            continue

        heading = _HEADING_RE.match(line)
        if heading:
            level = len(heading.group(1))
            title = heading.group(2).strip()
            while heading_stack and heading_stack[-1][0] >= level:
                heading_stack.pop()
            heading_stack.append((level, title))
            blocks.append(
                Block(
                    kind="heading",
                    text=line,
                    heading_path=heading_path(),
                    start_offset=line_start,
                    end_offset=line_start + len(line),
                )
            )
            i += 1
            continue

        fence = _FENCE_RE.match(line)
        if fence:
            start = i
            fence_start = line_start
            fence_end = offset
            i += 1
            while i < n:
                fence_end = offset
                offset += len(lines[i]) + 1
                if _FENCE_RE.match(lines[i]):
                    i += 1
                    break
                i += 1
            text = "\n".join(lines[start:i])
            blocks.append(
                Block(
                    kind="code",
                    text=text,
                    heading_path=heading_path(),
                    start_offset=fence_start,
                    end_offset=fence_end,
                )
            )
            continue

        if _TABLE_ROW_RE.match(line):
            start = i
            table_start = line_start
            table_end = offset
            i += 1
            while i < n and _TABLE_ROW_RE.match(lines[i]):
                table_end = offset
                offset += len(lines[i]) + 1
                i += 1
            text = "\n".join(lines[start:i])
            blocks.append(
                Block(
                    kind="table",
                    text=text,
                    heading_path=heading_path(),
                    start_offset=table_start,
                    end_offset=table_end,
                )
            )
            continue

        if _LIST_ITEM_RE.match(line):
            start = i
            list_start = line_start
            list_end = offset
            i += 1
            while i < n:
                nxt = lines[i]
                if _LIST_ITEM_RE.match(nxt) or (
                    nxt.strip() and (nxt.startswith(" ") or nxt.startswith("\t"))
                    and not _HEADING_RE.match(nxt)
                ):
                    list_end = offset
                    offset += len(nxt) + 1
                    i += 1
                else:
                    break
            text = "\n".join(lines[start:i])
            blocks.append(
                Block(
                    kind="list",
                    text=text,
                    heading_path=heading_path(),
                    start_offset=list_start,
                    end_offset=list_end,
                )
            )
            continue

        start = i
        para_start = line_start
        para_end = offset
        i += 1
        while i < n:
            nxt = lines[i]
            if not nxt.strip():
                break
            if (
                _HEADING_RE.match(nxt)
                or _FENCE_RE.match(nxt)
                or _TABLE_ROW_RE.match(nxt)
                or _LIST_ITEM_RE.match(nxt)
            ):
                break
            para_end = offset
            offset += len(nxt) + 1
            i += 1
        text = "\n".join(lines[start:i])
        blocks.append(
            Block(
                kind="paragraph",
                text=text,
                heading_path=heading_path(),
                start_offset=para_start,
                end_offset=para_end,
            )
        )

    # Offsets are tracked by advancing past each line's newline, so a
    # block ending on the last line (with no trailing newline) overshoots
    # the source length by one. Clamp to the source.
    for block in blocks:
        block.end_offset = min(block.end_offset, len(markdown))
    return blocks


def _split_long_sentence(sentence: str, heading_path: tuple[str, ...], block: Block) -> list[Block]:
    """Split one over-long sentence by words so it fits the char cap."""
    words = sentence.split(" ")
    pieces: list[Block] = []
    current = ""
    for word in words:
        candidate = f"{current} {word}".strip() if current else word
        if len(candidate) > MAX_CHARS - 100 and current:
            pieces.append(
                Block(
                    kind="paragraph",
                    text=current,
                    heading_path=heading_path,
                    start_offset=block.start_offset,
                    end_offset=block.end_offset,
                )
            )
            current = word
        else:
            current = candidate
    if current:
        pieces.append(
            Block(
                kind="paragraph",
                text=current,
                heading_path=heading_path,
                start_offset=block.start_offset,
                end_offset=block.end_offset,
            )
        )
    return pieces or [block]


def _split_paragraph(block: Block) -> list[Block]:
    """Split an oversized paragraph by sentence, then by line."""
    pieces: list[Block] = []
    for line in block.text.split("\n"):
        sentences = _SENTENCE_RE.split(line)
        current = ""
        for sentence in sentences:
            if len(sentence) > MAX_CHARS - 100:
                if current:
                    pieces.append(
                        Block(
                            kind="paragraph",
                            text=current,
                            heading_path=block.heading_path,
                            start_offset=block.start_offset,
                            end_offset=block.end_offset,
                        )
                    )
                    current = ""
                pieces.extend(
                    _split_long_sentence(sentence, block.heading_path, block)
                )
                continue
            candidate = f"{current} {sentence}".strip() if current else sentence
            if estimate_tokens(candidate) > MAX_TOKENS and current:
                pieces.append(
                    Block(
                        kind="paragraph",
                        text=current,
                        heading_path=block.heading_path,
                        start_offset=block.start_offset,
                        end_offset=block.end_offset,
                    )
                )
                current = sentence
            else:
                current = candidate
        if current:
            pieces.append(
                Block(
                    kind="paragraph",
                    text=current,
                    heading_path=block.heading_path,
                    start_offset=block.start_offset,
                    end_offset=block.end_offset,
                )
            )
    return pieces or [block]


def _split_table(block: Block) -> list[Block]:
    """Split a table only between rows, repeating header row and caption."""
    rows = block.text.split("\n")
    if len(rows) <= 2:
        return [block]
    header = rows[0]
    separator = rows[1] if re.match(r"^\s*\|?[\s:|-]+\|?\s*$", rows[1]) else None
    body_rows = rows[2:] if separator else rows[1:]
    prefix = "\n".join([header, separator]) if separator else header
    pieces: list[Block] = []
    current = [prefix]
    for row in body_rows:
        candidate = "\n".join(current + [row])
        if estimate_tokens(candidate) > MAX_TOKENS and len(current) > 1:
            pieces.append(
                Block(
                    kind="table",
                    text="\n".join(current),
                    heading_path=block.heading_path,
                    start_offset=block.start_offset,
                    end_offset=block.end_offset,
                )
            )
            current = [prefix, row]
        else:
            current.append(row)
    if len(current) > 1 or (len(current) == 1 and current[0] != prefix):
        pieces.append(
            Block(
                kind="table",
                text="\n".join(current),
                heading_path=block.heading_path,
                start_offset=block.start_offset,
                end_offset=block.end_offset,
            )
        )
    return pieces or [block]


def _split_code(block: Block) -> list[Block]:
    """Split code only at blank lines or function boundaries.

    Each piece re-emits the opening fence and language tag.
    """
    lines = block.text.split("\n")
    if len(lines) < 2:
        return [block]
    fence = lines[0]
    closing = lines[-1] if _FENCE_RE.match(lines[-1]) else None
    inner = lines[1:-1] if closing else lines[1:]
    pieces: list[Block] = []
    current: list[str] = []
    for line in inner:
        boundary = not line.strip() or bool(_FUNCTION_RE.match(line))
        candidate = "\n".join([fence] + current + [line] + ([closing] if closing else []))
        if boundary and current and estimate_tokens(candidate) > MAX_TOKENS:
            pieces.append(
                Block(
                    kind="code",
                    text="\n".join([fence] + current + ([closing] if closing else [])),
                    heading_path=block.heading_path,
                    start_offset=block.start_offset,
                    end_offset=block.end_offset,
                )
            )
            current = [line] if line.strip() else []
        else:
            current.append(line)
    if current or not pieces:
        pieces.append(
            Block(
                kind="code",
                text="\n".join([fence] + current + ([closing] if closing else [])),
                heading_path=block.heading_path,
                start_offset=block.start_offset,
                end_offset=block.end_offset,
            )
        )
    return pieces


def _split_list(block: Block) -> list[Block]:
    """Split a list only between items."""
    items = re.split(r"(?m)^(?=\s*(?:[-*+]|\d+[.)])\s+\S)", block.text)
    items = [item for item in items if item.strip()]
    if len(items) <= 1:
        return [block]
    pieces: list[Block] = []
    current = ""
    for item in items:
        candidate = f"{current}\n{item}" if current else item
        if estimate_tokens(candidate) > MAX_TOKENS and current:
            pieces.append(
                Block(
                    kind="list",
                    text=current,
                    heading_path=block.heading_path,
                    start_offset=block.start_offset,
                    end_offset=block.end_offset,
                )
            )
            current = item
        else:
            current = candidate
    if current:
        pieces.append(
            Block(
                kind="list",
                text=current,
                heading_path=block.heading_path,
                start_offset=block.start_offset,
                end_offset=block.end_offset,
            )
        )
    return pieces or [block]


def _split_by_words(text: str, max_chars: int) -> list[str]:
    """Last-resort word split so a piece fits the char cap.

    Used only when a block splitter still leaves a piece over the
    limit (its token budget ignores the breadcrumb length). The
    embedding service rejects over-limit input, so fitting wins over
    atomicity here.
    """
    words = text.split(" ")
    pieces: list[str] = []
    current = ""
    for word in words:
        candidate = f"{current} {word}".strip() if current else word
        if len(candidate) > max_chars and current:
            pieces.append(current)
            current = word
        else:
            current = candidate
    if current:
        pieces.append(current)
    return pieces or [text]


def _split_block(block: Block) -> list[Block]:
    """Split one oversized block without cutting inside an atomic unit."""
    if block.kind == "paragraph":
        return _split_paragraph(block)
    if block.kind == "table":
        return _split_table(block)
    if block.kind == "code":
        return _split_code(block)
    if block.kind == "list":
        return _split_list(block)
    return [block]


def _fits(text: str) -> bool:
    return estimate_tokens(text) <= MAX_TOKENS and len(text) <= MAX_CHARS


def _overlap_tail(body: str) -> str:
    """Last OVERLAP_TOKENS of a chunk body, cut at a word boundary."""
    tail_chars = OVERLAP_TOKENS * 4
    if len(body) <= tail_chars:
        return body
    tail = body[-tail_chars:]
    cut = tail.find(" ")
    return tail[cut + 1:] if cut != -1 else tail


def _make_chunk(
    index: int,
    body: str,
    breadcrumb: str,
    heading_path: tuple[str, ...],
    start_offset: int,
    end_offset: int,
) -> Chunk:
    text = f"{breadcrumb}\n\n{body}" if breadcrumb else body
    return Chunk(
        index=index,
        text=text,
        body=body,
        breadcrumb=breadcrumb,
        heading_path=list(heading_path),
        token_count=estimate_tokens(text),
        char_count=len(text),
        start_offset=start_offset,
        end_offset=end_offset,
    )


def chunk_markdown(
    markdown: str,
    page_title: str = "",
    page_url: str = "",
) -> list[Chunk]:
    """Chunk Markdown into frozen-config chunks with breadcrumbs.

    Stage 1 splits on headings into sections. Stage 2 packs each
    section's blocks into chunks capped at 512 tokens and 2048
    characters, splitting oversized blocks along their own boundaries.
    Overlap (about 60 tokens) applies only inside a section. A chunk
    under the 100-token floor is merged into the previous chunk of the
    same section when the merged chunk still fits.
    """
    if not markdown or not markdown.strip():
        return []
    title = page_title.strip()
    if not title:
        first = next(
            (b for b in parse_blocks(markdown) if b.kind == "heading"),
            None,
        )
        title = first.text.lstrip("#").strip() if first else ""

    blocks = parse_blocks(markdown)
    # Stage 1: group blocks into sections, one per heading. A heading
    # block starts a new section and is carried as its first block so
    # the heading text itself is embedded, not only the breadcrumb.
    sections: list[list[Block]] = []
    current: list[Block] = []
    for block in blocks:
        if block.kind == "heading" and current:
            sections.append(current)
            current = [block]
        else:
            current.append(block)
    if current:
        sections.append(current)

    chunks: list[Chunk] = []
    for section in sections:
        heading_path = section[0].heading_path if section else ()
        breadcrumb = _breadcrumb(title, heading_path)
        section_chunks: list[Chunk] = []
        pending: list[Block] = []
        pending_start = 0
        pending_end = 0

        def flush() -> None:
            nonlocal pending, pending_start, pending_end
            if not pending:
                return
            body = "\n\n".join(b.text for b in pending)
            section_chunks.append(
                _make_chunk(
                    len(chunks) + len(section_chunks),
                    body,
                    breadcrumb,
                    heading_path,
                    pending_start,
                    pending_end,
                )
            )
            pending = []

        for block in section:
            pieces = [block]
            if not _fits(
                f"{breadcrumb}\n\n{block.text}" if breadcrumb else block.text
            ):
                pieces = _split_block(block)
                # A splitter sizes by tokens and ignores the breadcrumb,
                # so a piece can still run past the char cap once the
                # breadcrumb is added. Split those pieces further by
                # words until each one fits with the breadcrumb.
                fitted: list[Block] = []
                for piece in pieces:
                    piece_text = (
                        f"{breadcrumb}\n\n{piece.text}"
                        if breadcrumb
                        else piece.text
                    )
                    if _fits(piece_text):
                        fitted.append(piece)
                    else:
                        budget = MAX_CHARS - len(breadcrumb) - 2
                        for part in _split_by_words(piece.text, budget):
                            fitted.append(
                                Block(
                                    kind=piece.kind,
                                    text=part,
                                    heading_path=piece.heading_path,
                                    start_offset=piece.start_offset,
                                    end_offset=piece.end_offset,
                                )
                            )
                pieces = fitted
            for piece in pieces:
                piece_text = piece.text
                trial_body = (
                    "\n\n".join([b.text for b in pending] + [piece_text])
                    if pending
                    else piece_text
                )
                trial = (
                    f"{breadcrumb}\n\n{trial_body}" if breadcrumb else trial_body
                )
                if pending and not _fits(trial):
                    flush()
                    # Overlap only inside a section: the next chunk
                    # opens with the tail of the previous chunk body.
                    if section_chunks:
                        overlap = _overlap_tail(section_chunks[-1].body)
                        pending = [
                            Block(
                                kind="paragraph",
                                text=overlap,
                                heading_path=heading_path,
                                start_offset=piece.start_offset,
                                end_offset=piece.end_offset,
                            )
                        ]
                        pending_start = piece.start_offset
                        pending_end = piece.end_offset
                        # The overlap plus this piece can still run
                        # over the cap; drop the overlap then.
                        overlap_trial = (
                            f"{breadcrumb}\n\n{overlap}\n\n{piece_text}"
                            if breadcrumb
                            else f"{overlap}\n\n{piece_text}"
                        )
                        if not _fits(overlap_trial):
                            pending = []
                if not pending:
                    pending_start = piece.start_offset
                pending.append(piece)
                pending_end = piece.end_offset
        flush()

        # Merge a trailing fragment under the floor into the previous
        # chunk of the same section when the merged chunk still fits.
        if len(section_chunks) > 1:
            last = section_chunks[-1]
            if last.token_count < MIN_CHUNK_TOKENS:
                prev = section_chunks[-2]
                merged_body = f"{prev.body}\n\n{last.body}"
                merged = (
                    f"{breadcrumb}\n\n{merged_body}" if breadcrumb else merged_body
                )
                if _fits(merged):
                    section_chunks[-2] = _make_chunk(
                        prev.index,
                        merged_body,
                        breadcrumb,
                        heading_path,
                        prev.start_offset,
                        last.end_offset,
                    )
                    section_chunks.pop()

        for chunk in section_chunks:
            chunk.index = len(chunks)
            chunks.append(chunk)

    return chunks
