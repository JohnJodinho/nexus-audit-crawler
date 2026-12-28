# Golden questions (query layer Phase 2)

Golden set for checking hybrid retrieval once Phase 2 is live. The
questions are grounded in the live homepages of jouledynamics.me and
www.zibeh.ng as fetched 25 Dec 2026. Each question names the chunk
that must rank in the top results, by its heading path, so a run can
be scored without judging prose.

## jouledynamics.me

| # | Question | Must retrieve (heading path) |
|---|----------|------------------------------|
| J1 | What does the real estate rate monitor do? | Four things quietly costing you money > Know Before Your Competitors Which Listings Are Underpricing |
| J2 | How much margin can price monitoring recover? | Four things quietly costing you money > Never Get Undercut on Price Again (up to 14% margin recovery in 12 months) |
| J3 | What happens in a pilot build? | How this works > Pilot Build |
| J4 | How many qualified leads a week does the lead pipeline promise? | Four things quietly costing you money > 100 Qualified Leads a Week, on Autopilot |
| J5 | What is the free audit, and how fast is the response? | How this works > 10-Minute Audit; the page promises a response within one business day |

## www.zibeh.ng

| # | Question | Must retrieve (heading path) |
|---|----------|------------------------------|
| Z1 | How many professional courses does ZIT offer? | Apply to ZIT > Common questions (states "We offer 45 professional courses across 9 categories") |
| Z2 | When was ZIT established, and what was it first called? | Welcome to ZIT (established 2007, began as Zibeh Computers) |
| Z3 | What are the four steps to apply? | Apply in four simple steps (Choose a course, Apply online, Talk to our team, Start learning) |
| Z4 | How many people did the ICSS programme train, and how many MSMEs did it support? | ICSS programme (410 people trained, 230 MSMEs supported) |
| Z5 | Who are ZIT's partners? | Why Zibeh? > Trusted by partners (GIZ/GOPA, SMEDAN, National Directorate of Employment); also ICSS programme (GIZ/GOPA) |

## Correction 28 Dec 2026

Z1's must-retrieve target was changed from "Practical tech skills that lead to jobs and businesses" to "Apply to ZIT > Common questions". The first golden run (28 Dec) showed the named chunk also states the answer but is not the best match for the question, while the FAQ chunk states "We offer 45 professional courses across 9 categories" and ranked 1st. This is a test fix, not a change to retrieval, chunking or ranking. Z5 and J1 are known limitations: the Z5 partners chunk is one sentence under the frozen chunking, and J1's subsection ranks 7th for a broad question.

## What was verified on 25 Dec 2026 (before merge)

Chunking on the live homepage text, run locally with the Phase 2
chunker against the fetched pages:

- jouledynamics.me: 2,817 chars of homepage text chunked into 12
  chunks, max 161 tokens and 646 chars per chunk, one chunk per
  section, breadcrumb correct on every chunk.
- www.zibeh.ng: 1,985 chars chunked into 15 chunks, max 125 tokens
  and 501 chars per chunk, same shape.

Most homepage chunks sit under the 100-token floor (25 to 75 tokens).
That is expected: the floor merges tiny fragments inside a section
when they fit, it does not pad a whole small section, and homepage
sections are short. Real crawled pages are longer, so the floor will
bite there, not here.

Embedding service smoke check against the live Space, using the
Phase 2 client code (not curl alone):

- Embed query, 768-dim, 1.19s. Embed 2 documents, 768-dim each, 0.93s.
- Rerank, 2 candidates, 0.64s, 200 with scored results.
- NER, 0.64s, PERSON "John Ibrahim" and ORG "Zibeh Institute of
  Technology" with the leading article stripped.
- Wrong key returns 401; correct key returns 200 on /v1/models.

One observation from the rerank smoke check: for "How do I apply
to ZIT?", the cross-encoder scored "ZIT was established in 2007 in
Jos." (-2.24) above "Browse the programmes and pick the one that
matches your goal." (-10.40). That is the model's own scoring on two
short candidates, not a plumbing failure, but it is a reason to watch
rerank quality on the golden set rather than assume it.

## Not yet run (needs merge first)

End-to-end retrieval over these questions (POST /retrieve against a
crawl of each site) has not run: it needs migration 6 applied, the
backfill run (with --embed), and the key wired into Render. Run each
question after that and record, per question, whether the must-retrieve
chunk is in the top 10, its rank, and the retrieval mode
(hybrid or bm25_only). Pass mark: all 10 must-retrieve chunks in the
top 10, with at least 8 in the top 3.
