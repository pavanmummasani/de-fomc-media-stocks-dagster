# 0006: FOMC texts, and word rules before an LLM

**Status:** Accepted

**Context:** The gold tables show returns around each rate decision. The next
question is whether the tone of the Fed's texts matters too. A tone score can come
from word rules, which are free, or from a large language model (LLM), which costs
money per text.

**Decision:**

- Load statements and minutes since 2020 from federalreserve.gov. The Fed has no
  API, so the source reads the links on its calendar page, and on the yearly page
  for years the calendar no longer shows.
- Download each document once. The run fails when the layout seems to have changed:
  a page without text, a list page without documents, or minutes without a
  statement. If only the statement links change, the last check notices it when
  the minutes come out, about three weeks later.
- Keep the text as published, with footnote marks and contact lines. Cleaning it
  belongs in the later scoring step, not in the raw table.
- Use a separate job. A change on the Fed's site must not stop the prices.
- Start with word rules and measure them on 496 sentences labelled by researchers
  (Shah et al. 2023, "Trillion Dollar Words"). Their other 1,984 sentences helped
  to write the rules. News headlines were rejected as labels: they report the rate
  decision, and often the market's reaction, which the project wants to explain.
- The rules score a macro F1 of 0.58. Next, try an LLM on the same 496 sentences,
  and pay to score every document only if it is clearly better.

**Consequence:** If the Fed corrects a document later, the table keeps the first
version. dlt remembers the loaded documents apart from the table, so deleting rows
does not load them again; to reload everything, drop the `<env>_raw_fomc` schema.
The labelled data is for non-commercial use, so it is downloaded for each
test and never stored here. It is also public, so an LLM may have seen it in
training and look better than it is. No table holds scores until the method is
chosen.

**Update 2026-12-15:** scoring is a transform, so each platform computes it
itself. The word rules and their test moved to the Databricks repo (its decision
record 0007, macro F1 0.585), and the Snowflake build gets its own copy. This repo
only loads the texts. Claude stays an option for later.
