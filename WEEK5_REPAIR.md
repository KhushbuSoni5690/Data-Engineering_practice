# Week 5 repair — one branch, complete files

## Apply once in PowerShell (venv)

This patch is based on main commit 60f5ba8. Save the downloaded patch to
Downloads as week5-repair.patch. Start with a clean working tree; the
patch changes code/docs only, never your data. Do not reset local work.

```powershell
git switch main
git status --short
git switch -c fix/week5-requirements
git apply --check "$HOME\Downloads\week5-repair.patch"
git apply "$HOME\Downloads\week5-repair.patch"
```

If --check reports an error, stop and share it; do not use --reject or reset.
The accompanying ZIP contains complete replacement files for review, but
applying the patch once is sufficient. Do not also copy them over afterwards.

## Run once per missing experiment in Ubuntu

Keep one terminal open. Enter Ubuntu from PowerShell, then activate the
existing environment in your project folder:

```powershell
wsl -d Ubuntu
```

```bash
source ~/.venvs/data-engineering/bin/activate
export DE_WEEK5_OUT="$HOME/de-week5-repair/partitioned"
python -m pytest tests/ -q
```

Do not install or replace your environment's packages just to apply this
repair. S5 does not need repeating: its observations and explanation are
already recorded. S6–S8 use two task slots by default, rather than all eight.

### S6: all four full-data layouts

```bash
python -m week5.session6_partition_by_write --output-dir "$DE_WEEK5_OUT"
```

This reads your existing data/orders_clean_spark. Outputs go to Ubuntu's
home filesystem, avoiding the previous large write through /mnt/c. Your
old layouts stay intact. Customer partitioning is still 10,000 folders,
but one task per customer key avoids the earlier eight-files-per-customer
pattern. All four rows of the S6 comparison are saved automatically.

Do not delete outputs between runs. A rerun reuses successful matching
writes with receipts, retaining their original measured write durations.
If a write was interrupted, rebuild only that layout, for example:

```bash
python -m week5.session6_partition_by_write --output-dir "$DE_WEEK5_OUT" --layouts by_customer --rebuild
```

Size metrics include hidden receipt/support files. File counts include only
.parquet files. Eight customer shuffle buckets can differ in workload;
this optimisation does not make customer folder partitioning a good design.

### S7: fair month comparison and required UI review

```bash
python -m week5.session7_partition_pruning --baseline-dir "$DE_WEEK5_OUT/unpartitioned" --partitioned-dir "$DE_WEEK5_OUT/by_month" --pause-ui
```

After measurements, the terminal prints a Spark UI URL and waits. Open it
while the process remains running. In SQL/DataFrame, inspect completed
baseline and partitioned aggregation queries. Job groups label warm-up
and measured run numbers. Open the final Scan parquet node and compare
number of files read / size of files read. Also inspect the status-only
query. If the printed WSL IP is inaccessible, try localhost with the same
port. Record your observed values at the terminal prompt and press Enter;
they will be saved in the S7-UI notes block. Never copy guessed figures.

SQL filesSize is selected file size, not actual disk traffic. Timing covers
actions on already constructed DataFrames, not initial directory listing.
Five-run medians and raw timings are saved automatically. Warm-ups are
excluded. OS caches are not cleared. Both queries use count plus sum(amount)
to require a data-column read. If SQL metric extraction is unavailable on
your Spark version, the UI comparison supplies the missing evidence.

### S8: deliberate small files, compact, compare

```bash
python -m week5.session8_small_files_compaction --output-dir "$DE_WEEK5_OUT" --target-files 8
```

This performs the requested full-data repartition(200) month write (up to
about 4,800 files for 24 months), followed by an eight-task month-preserving
write (up to about 192 files). These are estimates; actual counts and
medians are saved under S8. The customer layout is not used here.
Output directories are separate. Completed outputs are reused on rerun.
--rebuild deliberately recreates both S8 layouts if needed.

Row-content comparison includes duplicate multiplicity. It requires
shuffle work, but never collects the full dataset to Python. Tiny tests
exercise the same compaction partitioning function. The supplied four
partitioning design answers require no additional edits.

## Completion checklist — do not mark complete prematurely

- S5: recorded counts, timing/UI stages and repartition/coalesce guidance;
  original nine-file cause explicitly qualified, not claimed proven.
- S6: four successful full-input writes; four metric blocks contain folder
  counts, file counts, total MB and measured write time.
- S7: five runs per layout, medians, both month plans, non-partition status
  plan and a recorded real Spark UI comparison.
- S8: measured small/compact file counts, five-run query medians, contents
  preserved, both tmp_path tests passing and four design paragraphs present.
- No pending result blocks remain for experiments actually run. Keep honest
  pending labels if an operation fails or is skipped.

## Save the completed repair in PowerShell (venv)

Exit Ubuntu after scripts finish. Review the complete changes:

```powershell
git status --short
git diff --stat
git diff --check
```

Stage the repair files and generated notes, review, commit and push from
PowerShell. Do not add data directories. The ZIP includes no generated data.

```powershell
git add README.MD WEEK5_REPAIR.md common/spark_session.py conftest.py week5 tests/test_partitioning.py notes/week4-5-answers.md notes/partitioning-decisions.md
git diff --cached --check
git commit -m "Complete Week 5 session requirements and validation"
git push -u origin fix/week5-requirements
```

PR title: Complete Week 5 session requirements and validation.
Describe the measured local results and UI review only after those steps
finish. Merge, then switch to main and pull --ff-only as usual.
