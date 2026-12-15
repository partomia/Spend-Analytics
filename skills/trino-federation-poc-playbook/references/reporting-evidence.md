# Evidence-built report (DOCX, PDF, CSV/XLSX)

## Build
- python-docx for the DOCX, matplotlib for charts, LibreOffice headless (`soffice --headless --convert-to pdf
  --outdir <dir> <file>`) for the PDF, openpyxl for XLSX. Two passes for the contents page numbers: build, convert,
  find each heading's page with pdftotext, rebuild with the numbers.
- Every table/chart reads its evidence file and prints a short source line (file name only, no repo path).

## Neutral names (mandatory for anything sent out)
- One mapping file (literal pairs longest-first, then regex for ids: env ids, VW ids, connector ids, query-id
  suffixes, hosts, IPs) applied by one function to every string: headings, paragraphs, table cells, captions,
  chart labels, CSV/XLSX cells, docx core properties.
- Apply it before any truncation, or a cut name slips through ("federal-trin").
- Evidence file names containing real names are shown neutralised with a note; the repo keeps the originals.
- Final check: extract text of the PDF, every XML part of the DOCX, CSV and every XLSX cell/sheet name; grep
  case-insensitive for user, warehouse, env, id, org, hostname, IP and query-id patterns; zero hits required. Reuse the
  same check on decks and side studies.

## Layout lessons
- Table headers: repeat header row, cantSplit rows, keep-with-next on the header and first data row; after the PDF,
  check every caption shares a page with its table's first row (compare whitespace-free text so wrapped cells match).
- Never truncate cell text; let it wrap. Wide fixed widths per table when the auto width fails.
- Avoid near-empty pages from a page break after a short spill.
- After any insertion, table numbers shift: re-derive cross-references (decks cite table numbers).
- Render every changed page to PNG (pdftoppm) and look; compare old vs new page text hashes to find changed pages.

## Framing rules that reviewers asked for
- No "faster" without the compute next to it; production size framed as scaling behaviour.
- Label each figure's run (date, vCPU, tuned/untuned); state units (% of one core vs % of host).
- Measured vs inferred; same-engine comparisons for techniques; no parity claim against vendor figures.
- Findings section must match sections 1-N after every revision (remove stale caveats, e.g. extrapolations replaced
  by measurements).
- A final version for the customer: "Report build <date>", no internal revision list, no other projects' rows, no CLI
  commands with ids, no commit hash on the cover.
