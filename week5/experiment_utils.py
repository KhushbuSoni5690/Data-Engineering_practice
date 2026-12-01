"""Small shared helpers for repeatable Week 5 experiments."""
import json
import math
from pathlib import Path
from statistics import median
from time import perf_counter
from pyspark.sql import functions as F
from common.storage_utils import count_files, dir_size_mb


def stats(path):
    path = Path(path)
    folders = sum(p.is_dir() and "=" in p.name for p in path.iterdir())
    return {"folders": folders, "files": count_files(path, ".parquet"),
            "size_mb": round(dir_size_mb(path), 6)}


def separate_paths(source, destination):
    a, b = Path(source).resolve(), Path(destination).resolve()
    if a == b or a in b.parents or b in a.parents:
        raise ValueError("Input and output must be separate, non-nested directories")


def update_notes(path, section, body):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    text = path.read_text(encoding="utf-8") if path.exists() else "# Week 5 results\n"
    start, end = f"<!-- {section}-RESULTS-START -->", f"<!-- {section}-RESULTS-END -->"
    block = start + "\n" + body + "\n" + end
    if start in text and end in text:
        before, rest = text.split(start, 1)
        text = before + block + rest.split(end, 1)[1]
    else:
        text += "\n\n" + block + "\n"
    path.write_text(text, encoding="utf-8")


def table(headers, rows):
    return "\n".join(["| " + " | ".join(headers) + " |",
                       "| " + " | ".join(["---"] * len(headers)) + " |"] +
                      ["| " + " | ".join(map(str, row)) + " |" for row in rows])


def write_once(frame, destination, source, column=None, rebuild=False, description=""):
    """Reuse only successful outputs from this implementation with matching provenance."""
    separate_paths(source, destination)
    path = Path(destination)
    receipt = path / "_experiment.json"
    source_files = sorted((str(p.relative_to(source)), p.stat().st_size, p.stat().st_mtime_ns)
                          for p in Path(source).rglob("*.parquet"))
    provenance = {"source": str(Path(source).resolve()), "files": source_files,
                  "column": column, "description": description}
    # JSON round trip normalises tuples to lists.
    provenance = json.loads(json.dumps(provenance))
    if path.exists() and not rebuild:
        if receipt.exists() and (path / "_SUCCESS").exists():
            old = json.loads(receipt.read_text())
            if old["provenance"] == provenance:
                print(f"Reusing completed output: {path}", flush=True)
                return old["write_seconds"]
        raise ValueError(f"{path} already exists without a matching receipt. Use --rebuild deliberately.")
    print(f"Writing {path} ...", flush=True)
    start = perf_counter()
    writer = frame.write.mode("overwrite" if rebuild else "errorifexists")
    if column:
        writer = writer.partitionBy(column)
    writer.parquet(str(path))
    elapsed = perf_counter() - start
    receipt.write_text(json.dumps({"provenance": provenance, "write_seconds": elapsed}, indent=2))
    return elapsed


def scan_metrics(query):
    """Read actual SQL scan metrics after execution; private API, best-effort only."""
    found = []
    def visit(node):
        name = node.nodeName()
        if name == "AdaptiveSparkPlan":
            visit(node.executedPlan())
            return
        if "QueryStage" in name:
            visit(node.plan())
            return
        if "Scan" in name:
            values = {}
            it = node.metrics().iterator()
            while it.hasNext():
                entry = it.next()
                values[str(entry._1())] = int(entry._2().value())
            found.append(values)
        children = node.children().iterator()
        while children.hasNext():
            visit(children.next())
    try:
        visit(query._jdf.queryExecution().executedPlan())
    except Exception as exc:
        return {"unavailable": str(exc).splitlines()[0]}
    return {key: sum(v[key] for v in found if key in v)
            for key in ("numFiles", "filesSize", "numPartitions")
            if any(key in v for v in found)}


def benchmark_pair(spark, frames, runs=5):
    if runs < 1:
        raise ValueError("runs must be positive")
    times, answers, scans = {k: [] for k in frames}, {}, {}
    keys = list(frames)
    # One untimed warm-up for each; alternate execution order for measured rounds.
    for round_no in range(runs + 1):
        for name in (keys if round_no % 2 == 0 else list(reversed(keys))):
            spark.sparkContext.setJobGroup(f"{name}-run-{round_no}",
                                          f"{name}: {'warm-up' if round_no == 0 else 'measured '+str(round_no)}")
            query = frames[name].agg(F.count("*").alias("rows"), F.sum("amount").alias("amount"))
            start = perf_counter()
            row = query.collect()[0]
            elapsed = perf_counter() - start
            answers[name] = (row.rows, row.amount)
            scans[name] = scan_metrics(query)
            if round_no:
                times[name].append(elapsed)
                print(f"{name} run {round_no}: {elapsed:.3f}s", flush=True)
    a, b = (answers[k] for k in keys)
    same_sum = (a[1] is None and b[1] is None) or (
        a[1] is not None and b[1] is not None and math.isclose(float(a[1]), float(b[1]), rel_tol=1e-10, abs_tol=1e-6))
    if a[0] != b[0] or not same_sum:
        raise AssertionError(f"Query results differ: {answers}")
    return {k: {"runs_seconds": times[k], "median_seconds": median(times[k]),
                "rows": answers[k][0], "amount": str(answers[k][1]), "scan_metrics": scans[k]}
            for k in keys}


def same_rows(left, right):
    right = right.select(*left.columns)
    if left.exceptAll(right).limit(1).count() or right.exceptAll(left).limit(1).count():
        raise AssertionError("Row contents differ, including duplicate multiplicities")
