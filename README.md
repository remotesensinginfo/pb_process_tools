# PB Process Tools

[![Tests](https://github.com/remotesensinginfo/pb_process_tools/actions/workflows/main.yml/badge.svg)](https://github.com/remotesensinginfo/pb_process_tools/actions/workflows/main.yml)
[![Documentation Status](https://readthedocs.org/projects/pb-process-tools/badge/?version=latest)](https://pb-process-tools.readthedocs.io/en/latest/?badge=latest)

Tools for batch processing workflows as a set of jobs backed by a PostgreSQL job queue. Workflows can execute either on an HPC cluster using Slurm (including job arrays), on a local Linux/macOS workstation using GNU Parallel, or on Windows using PowerShell (5.1+ and 7+).

## Documentation

Full documentation, installation guides, CLI references, and examples (including the Gemini code-generation skill) are available online at:

- **Online Documentation**: https://pb-process-tools.readthedocs.io

## Installation

Install `pb_process_tools` (v4.2.0, core dependencies: `sqlalchemy>=2.0`, `tqdm`, `psycopg`) from the source directory (where `pyproject.toml` is located):

```bash
pip install .
```

> **Note**: Pure-Python `psycopg` uses your system PostgreSQL client library (`libpq` — e.g., via `conda install -c conda-forge psycopg`, `brew install libpq`, or `apt install libpq5`). Alternatively, install `pip install "psycopg[binary]"`.

Optional extras:

```bash
pip install ".[geospatial]"   # Adds rsgispy for gdal_image / gdal_vector / hdf5 checks
pip install ".[dev]"          # Adds pytest, black, and pylint
pip install ".[docs]"         # Adds Sphinx documentation dependencies
```

## Quick Start

1. Provide your PostgreSQL SQLAlchemy connection string (for example in a file `db_conn.txt` containing `postgresql+psycopg://user:password@host:5432/dbname`, or via the `PBPT_DB_CONN_STR` environment variable).
2. Generate a template workflow with a unique `--table` name for the task (defaults to `.ps1` PowerShell scripts on Windows and `.sh` Bash/GNU Parallel scripts on Linux/macOS, or pass `--shell powershell` / `--shell bash`):

```bash
pbpt_gen_template --output /path/to/out/dir --dbfile db_conn.txt --table my_task_jobs
```

3. Implement `ProcessCmd.do_processing()` in `perform_analysis.py` and job discovery in `GenCmds.gen_command_info()` in `gen_cmds.py`.
4. Populate the queue, run, monitor, verify outputs, and clean up:

```bash
./run_gen_cmds.sh                # Populate queue & generate execution scripts (Linux/macOS)
./run_exe_analysis.sh            # Run jobs (GNU Parallel or sbatch)
./run_status.sh --watch          # Monitor live progress, throughput, and ETA
./run_checks.sh -w 8             # Parallel output verification
./run_errors.sh                  # Inspect errored/incomplete jobs
pbpt_clean_db -d db_conn.txt --drop --completed -y   # Tidy leftover queue tables
```

On Windows PowerShell, use the generated `.ps1` wrappers (`.\run_gen_cmds.ps1`, `.\run_exe_analysis.ps1`, `.\run_status.ps1`, `.\run_checks.ps1`, `.\run_errors.ps1`, `.\run_reset_errs.ps1`).
