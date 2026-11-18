# market-data/dataset-prep

Python CLI that turns provider files and generators into tick files.

Scope, strategy, work packages and the gate are in [AGENTS.md](AGENTS.md). Project-wide rules: [constitution](../../docs/CONSTITUTION.md).

## The first real dataset (E2a.10)

Binance spot aggregate trades, every trade, for the 10 symbols and 12 months in [`datasets/first-real.txt`](datasets/first-real.txt) (2025-11 to 2026-10). You run it; an agent never does. Everything goes through one command, `dataset-prep first-real STEP`, which runs the ordinary `download`, `binance`, `check` and `instruments` commands with that scope. `make` is a thin wrapper (Git Bash); in PowerShell call the command directly (from this folder).

**Before you start.** Disk: about 17.3 GB of zips, plus about 11 GB of tick files (the figures are from a dry run and a one-month trial; the real run records its own numbers below). `uv` installed. Whether Binance data may be used in a course project is an open question ([open-questions](../../docs/agent/open-questions.md)); settle it before you download.

| Step | Git Bash | PowerShell | What it does |
|---|---|---|---|
| 1 dry-run | `make first-real STEP=dry-run` | `uv run dataset-prep first-real dry-run` | asks the sizes only (HEAD): files, bytes, free disk. Downloads nothing. |
| 2 download | `make first-real STEP=download` | `uv run dataset-prep first-real download` | fetches into `data/raw/binance/`, resumes cut files, verifies every SHA-256. Safe to run again: verified files are skipped. |
| 3 convert | `make first-real STEP=convert` | `uv run dataset-prep first-real convert` | one process per symbol (`JOBS`, default 4; `--jobs N`) into `data/datasets/binance-2025-11_2026-10/`. Refuses a non-empty folder. |
| 4 check | `make first-real STEP=check` | `uv run dataset-prep first-real check` | the E2a.6 quality report: format, gaps, order, duplicates, rows per symbol and day. |
| 5 instruments | `make first-real STEP=instruments` | `uv run dataset-prep first-real instruments` | writes `instruments.json` next to the manifest (real tick sizes, E2a.7). |

`STEP=all` runs steps 2 to 5 and stops at the first one that fails.

- **Progress and failure of `convert`:** it prints a line when each symbol starts, one about every 10 seconds (`[BTCUSDT] 2026-03 (5/12) 41,200,000 rows, 98,000 rows/s, 7m02s`: the month it is in and how many of the symbol's files that is), one when a symbol is done, and `k/n symbols finished`. `--progress-seconds N` changes the interval (`binance` command; 0 keeps only start and done). The first failure stops all workers at once and prints `error: <SYMBOL>: <file>: <reason>`, then says what was kept (the symbols that finished stay in `<dataset>.partial`: see the next point). A `worker process died` message means a process was killed from outside or ran out of memory: run `uv run dataset-prep first-real convert --jobs 1` to see the real error. Ctrl-C stops it cleanly.
- **Resume after a cut:** run `download` again (it skips verified files). `convert` writes into `<dataset>.partial`, next to the dataset folder, and each finished symbol is kept there with a small marker. If the conversion fails, is interrupted (Ctrl-C) or the machine stops, **run the same command again**: the symbols that finished are not converted again (it says `resuming: 7 of 10 symbols already converted`), the others are, and when all are there the folder is renamed to the dataset. The result is byte for byte what one uninterrupted run writes (the manifest keeps the first run's creation time). A kept symbol is converted again if its input files changed (names or sizes) or its marker or files are damaged. A partial that belongs to another dataset is refused; `dataset-prep binance ... --fresh` throws the partial away and starts over, and so does deleting the `.partial` folder. The checksums of the kept files are not re-verified on a resume: `check` does that for the finished dataset. A conversion made by an older version of this tool wrote straight into the dataset folder: delete that folder before the first run of this version.
- **Time:** convert runs at about 99,000 rows per second per process, so with 4 processes expect roughly an hour or more (BTCUSDT is about a third of the rows and is converted by one process); check runs at about 230,000 rows per second per process. The real figures are recorded in the WP's Result ([E2a.10](../../docs/wp/E2a.10.md)).
- **A month that does not exist** for a symbol (a pair listed late) makes `download` report it as missing and exit 1: it is never a silent gap.
- **More symbols later:** copy `datasets/first-real.txt`, change `symbols` and `dataset`, and pass it: `make first-real STEP=all LIST=datasets/more.txt`. The download skips what is already there; the symbols go into a new dataset.
- **Where the stack reads it:** the replay mounts the folder given by `DATASETS_DIR` (E0.15), the parent of the dataset folders.
