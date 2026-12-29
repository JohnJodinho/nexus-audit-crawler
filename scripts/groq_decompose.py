"""One working request end to end: decompose a question with Groq.

Calls the real Groq API and splits a compound question into
sub-questions with the LLM, the same split the multi-hop ask path
uses. This is the smoke test for the Groq integration: it proves
the key, the base URL and the model all work, with the failure
handling from app.llm_client in place.

How to run it, from the repo root:

    PYTHONPATH="." GROQ_API_KEY=<key> python scripts/groq_decompose.py ["question"]

The question is optional. With no argument it uses the reference
question, "What is this business about, and who are the key
decision makers?". The model comes from GROQ_MODEL when set,
else the default openai/gpt-oss-20b. The key is read from
GROQ_API_KEY only. It is never hard-coded, never printed, and
never logged. If GROQ_API_KEY is not set, the script says so
plainly and exits without making a request.

On success it prints the sub-questions, one per line, and the LLM
status. On an LLM failure it prints the error plainly and exits
non-zero; the ask endpoint falls back to single-hop in that case,
so a failure here is a warning about the LLM, not about the ask
path. On a rate limit it prints the retry-after, so the wait is
explicit.
"""

from __future__ import annotations

import asyncio
import os
import sys

from app.llm_client import LLMError, get_llm_client, llm_configured
from app.multi_hop import decompose_question

REFERENCE_QUESTION = (
    "What is this business about, and who are the key decision makers?"
)


async def main() -> int:
    if not llm_configured():
        print(
            "GROQ_API_KEY is not set, so the LLM is not "
            "configured. No request was made. Set GROQ_API_KEY "
            "in the environment (see https://console.groq.com/keys) "
            "and run it again.",
            file=sys.stderr,
        )
        return 2
    question = " ".join(sys.argv[1:]).strip() or REFERENCE_QUESTION
    model = os.environ.get("GROQ_MODEL") or "openai/gpt-oss-20b"
    print(f"Model: {model}")
    print(f"Question: {question}")
    client = get_llm_client()
    try:
        sub_questions = await decompose_question(question, client)
    except LLMError as exc:
        print(f"LLM call failed: {exc}", file=sys.stderr)
        print(f"LLM status: {client.last_llm_status}", file=sys.stderr)
        return 1
    print(f"Sub-questions ({len(sub_questions)}):")
    for index, sub_question in enumerate(sub_questions, start=1):
        print(f"  {index}. {sub_question}")
    print(f"LLM status: {client.last_llm_status}")
    return 0


if __name__ == "__main__":
    raise SystemExit(asyncio.run(main()))
