# Working rules for long PoC sessions

## Secrets and safety
- Secrets only from .env; never printed, never on the command line (stdin or env for sqlplus/mysql); scrub passwords
  from any captured log or traceback; scan the staged diff for .env values before every commit.
- Read-only on sources (V$ views, performance_schema, docker stats). Never touch other projects' workloads.
- Before deleting anything (warehouse files, decks, repo files), confirm with the owner and keep a verified copy.

## Shell pitfalls seen (zsh on macOS)
- No word splitting of unquoted variables in loops: use explicit lists or arrays.
- `timeout` is not installed by default; `--include=*.py` globs fail in zsh (quote them); ugrep complexity limits on
  long `.{0,40}` patterns - use /usr/bin/grep.
- Use `set -o pipefail` on filtered commands and report real exit codes. A trailing `grep -v` that filters out
  every line exits 1 (false failure, e.g. when all API calls returned 200): check the output, not just the code.
- Long foreground commands: run in the background and wait on a completion marker; time-box cluster work to the
  cluster window.

## Git
- No attribution trailers; check every commit message before pushing.
- Commit locally as you go; push only on the user's go. Stage explicit paths (never `git add -A`) so unrelated or
  staged-by-someone-else files are not swept in; check `git status` before committing.
- Licensed binaries (drivers) and customer decks stay out of git; add ignore entries.

## Process
- Stop at each agreed STOP point with the table; wait for the next go.
- When a platform change fails, stop and report the exact error; do not try alternatives on a broken warehouse.
- Record originals before any size or config change; revert immediately after the block.
- Prove mechanisms (pushdown, parallelism, cache) before timing; report "not run" rather than invent.
- Keep a memory of user rules (e.g. no attribution, explore the environment before federation work).
