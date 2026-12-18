"""Command line of the ML pipeline (FR-MLP-01).

    ml\\pipeline\\.venv\\Scripts\\python -m telemetry_ml validate  --dataset simulator\\data\\d1
    ml\\pipeline\\.venv\\Scripts\\python -m telemetry_ml baselines --dataset simulator\\data\\d1
    ml\\pipeline\\.venv\\Scripts\\python -m telemetry_ml eda       --dataset simulator\\data\\d1
    ml\\pipeline\\.venv\\Scripts\\python -m telemetry_ml train     --version 1.0.0
    ml\\pipeline\\.venv\\Scripts\\python -m telemetry_ml seeds     --version 1.0.0   (validation day only)
    ml\\pipeline\\.venv\\Scripts\\python -m telemetry_ml gate      --version 1.0.0 --confirm-test-scoring

Reports go to ml/reports/ (committed); every run is logged in ml/tracking/runs.jsonl.
"""

from __future__ import annotations

import argparse
import json
import sys
import time
from pathlib import Path
from typing import Any

from .data import Dataset, SplitPlan
from .host import disable_power_throttling
from .tracking import REPO, log_run

REPORTS = REPO / "ml" / "reports"


def rel(path: Path) -> str:
    """Repo-relative path for the run log (the log is public: no local user paths)."""
    try:
        return path.resolve().relative_to(REPO).as_posix()
    except ValueError:
        return path.name


def write_json(path: Path, data: Any) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(data, indent=2, default=str) + "\n", encoding="utf-8", newline="\n")


def cmd_validate(args: argparse.Namespace) -> int:
    from .validate import validate

    dataset = Dataset(args.dataset)
    report = validate(dataset)
    out = args.out or REPORTS / f"validation-{dataset.manifest['dataset']['name'].lower()}.json"
    write_json(out, report.as_dict())
    log_run(
        "validate",
        {
            "what": "data validation and label QA",
            "dataset": report.dataset,
            "manifest_sha256": dataset.manifest_sha256,
            "ok": report.ok,
            "report": rel(out),
        },
    )
    print(
        f"{report.dataset}: {report.rows:,} rows, prevalence {report.prevalence:.4%}, ok={report.ok} -> {out}"
    )
    return 0 if report.ok else 1


def cmd_baselines(args: argparse.Namespace) -> int:
    from .baselines import B2, RULE_EPISODES, rule_flags, tune
    from .steps import evaluate_split, load_split

    dataset = Dataset(args.dataset)
    plan = SplitPlan()
    unseen = plan.choose_unseen(dataset.services)
    seen = [s for s in dataset.services if s not in unseen]
    t0 = time.perf_counter()
    val = load_split(dataset, plan, "val", services=seen)
    print(
        f"validation day: {len(val.frame):,} rows, {len(val.incidents)} incidents "
        f"({time.perf_counter() - t0:.0f} s)"
    )
    results: dict[str, Any] = {"dataset": dataset.manifest["dataset"]["name"], "unseen_services": unseen}
    b2_flags = rule_flags(val.frame, B2)
    results["B2"] = {
        "rule": B2.as_dict(),
        "val": evaluate_split(val, b2_flags.astype(float), b2_flags, calibrated=False, policy=RULE_EPISODES),
    }
    b2t, trace = tune(val.frame)
    b2t_flags = rule_flags(val.frame, b2t)
    results["B2t"] = {
        "rule": b2t.as_dict(),
        "tuned_on": "val (in-sample here; the fair comparison is on test)",
        "search": trace,
        "val": evaluate_split(
            val, b2t_flags.astype(float), b2t_flags, calibrated=False, policy=RULE_EPISODES
        ),
    }
    out = args.out or REPORTS / "baselines" / "b2-val.json"
    write_json(out, results)
    summary = {
        k: {
            "event_f1": results[k]["val"]["event"]["f1"],
            "incident_recall": results[k]["val"]["episode"]["incident_recall"],
            "false_alerts_per_100_instance_days": results[k]["val"]["episode"][
                "false_alerts_per_100_instance_days"
            ],
            "lead_time_median_s": results[k]["val"]["episode"]["lead_time_median_s"],
        }
        for k in ("B2", "B2t")
    }
    log_run(
        "baselines",
        {
            "what": "B2 and B2t on the validation day",
            "manifest_sha256": dataset.manifest_sha256,
            "seed": plan.seed,
            "b2t_rule": b2t.as_dict(),
            "metrics": summary,
            "report": rel(out),
        },
    )
    print(json.dumps(summary, indent=2))
    return 0


def cmd_eda(args: argparse.Namespace) -> int:
    from .eda import run_eda

    dataset = Dataset(args.dataset)
    out = args.out or REPORTS / "eda"
    run_eda(dataset, out)
    log_run("eda", {"what": "EDA report", "manifest_sha256": dataset.manifest_sha256, "report": rel(out)})
    print(f"EDA report -> {out / 'eda-report.md'}")
    return 0


def compact(report: dict[str, Any]) -> dict[str, Any]:
    """Headline numbers per candidate for the run log."""
    out = {}
    for name, r in report["candidates"].items():
        event, episode = r["val"]["event"], r["val"]["episode"]
        out[name] = {
            "pr_auc": event["pr_auc"],
            "precision": event["precision"],
            "recall": event["recall"],
            "f1": event["f1"],
            "incident_recall": episode["incident_recall"],
            "false_alerts_per_100_instance_days": episode["false_alerts_per_100_instance_days"],
            "lead_time_median_s": episode["lead_time_median_s"],
            "threshold": r["threshold"]["value"],
            "serving_p99_ms": r.get("serving", {}).get("p99_ms"),
        }
    return out


def cmd_train(args: argparse.Namespace) -> int:
    from .training import TrainConfig, train

    dataset = Dataset(args.dataset)
    config = TrainConfig(seed=args.seed, semver=args.version)
    report = train(dataset, config)
    out = args.out or REPORTS / "models" / f"train-val-seed{args.seed}.json"
    write_json(out, report)
    summary = compact(report)
    log_run(
        "train",
        {
            "what": "candidates on the validation day (spec 9.5)",
            "manifest_sha256": dataset.manifest_sha256,
            "seed": args.seed,
            "winner": report["winner"],
            "artefact": report.get("artefact"),
            "leakage_ok": report["leakage"]["ok"],
            "metrics": summary,
            "report": rel(out),
        },
    )
    print(
        json.dumps({"winner": report["winner"], "leakage_ok": report["leakage"]["ok"], **summary}, indent=2)
    )
    return 0 if report["leakage"]["ok"] else 1


def cmd_seeds(args: argparse.Namespace) -> int:
    from .seeds import seed_study

    dataset = Dataset(args.dataset)
    report = seed_study(dataset, args.version)
    out = args.out or REPORTS / "models" / f"seeds-{args.version}.json"
    write_json(out, report)
    log_run(
        "seeds",
        {
            "what": "five training seeds on the validation day (spec 9.6)",
            "manifest_sha256": dataset.manifest_sha256,
            "model": args.version,
            "summary": report["summary"],
            "report": rel(out),
        },
    )
    print(json.dumps(report["summary"], indent=2))
    return 0


def cmd_gate(args: argparse.Namespace) -> int:
    from .baselines import StaticRule
    from .documents import evaluation_html, model_card
    from .gate import MAX_TEST_SCORINGS, record_in_manifest, run_gate
    from .registry import MODEL_NAME, REGISTRY
    from .tracking import test_scorings

    used = test_scorings()
    if not args.confirm_test_scoring:
        print(
            f"the gate scores the TEST split ({used} of {MAX_TEST_SCORINGS} scorings used, spec 9.3); "
            "run it once per release candidate with --confirm-test-scoring"
        )
        return 2
    if used >= MAX_TEST_SCORINGS:
        print(f"refused: {used} test scorings already used, spec 9.3 allows {MAX_TEST_SCORINGS}")
        return 2
    out = args.out or REPORTS / "gate" / f"gate-{args.version}.json"
    if out.exists():
        print(f"refused: {rel(out)} exists, this candidate was already scored")
        return 2
    dataset = Dataset(args.dataset)
    b2t = None
    tuned = REPORTS / "baselines" / "b2-val.json"
    if tuned.exists():
        b2t = StaticRule(**json.loads(tuned.read_text("utf-8"))["B2t"]["rule"])
    report = run_gate(dataset, args.version, b2t=b2t)
    report["report_path"] = rel(out)
    write_json(out, report)
    folder = REGISTRY / MODEL_NAME / args.version
    manifest = json.loads((folder / "manifest.json").read_text("utf-8"))
    (folder / "model_card.md").write_text(model_card(report, manifest), "utf-8", newline="\n")
    (folder / "evaluation_report.html").write_text(evaluation_html(report), "utf-8", newline="\n")
    record_in_manifest(args.version, report, rel(out))
    run_id = log_run(
        "gate",
        {
            "what": f"ML gate: test scoring of {MODEL_NAME}/{args.version} (spec 9.7)",
            "manifest_sha256": dataset.manifest_sha256,
            "model": args.version,
            "must_met": report["must_met"],
            "must_total": report["must_total"],
            "targets": {t["id"]: t["met"] for t in report["targets"]},
            "report": rel(out),
        },
        test_scoring=True,
    )
    print(json.dumps({"run": run_id, "targets": {t["id"]: t["met"] for t in report["targets"]}}, indent=2))
    return 0


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="telemetry_ml", description=__doc__.split("\n", 1)[0])
    sub = parser.add_subparsers(dest="command", required=True)
    for name, fn, help_text in (
        ("validate", cmd_validate, "data validation and label QA"),
        ("baselines", cmd_baselines, "B2 and B2t on the validation day"),
        ("eda", cmd_eda, "exploratory data analysis report"),
        ("train", cmd_train, "train, calibrate and select a model; package it with --version"),
        ("seeds", cmd_seeds, "five training seeds of a registered model on the validation day"),
        ("gate", cmd_gate, "ML gate: the single test scoring of a release candidate"),
    ):
        p = sub.add_parser(name, help=help_text)
        p.add_argument("--dataset", type=Path, default=REPO / "simulator" / "data" / "d1")
        p.add_argument("--out", type=Path)
        p.set_defaults(func=fn)
        if name == "train":
            p.add_argument("--seed", type=int, default=42)
            p.add_argument("--version", help="semantic version to register the winner under")
        if name in ("seeds", "gate"):
            p.add_argument("--version", required=True, help="registered version to evaluate")
        if name == "gate":
            p.add_argument("--confirm-test-scoring", action="store_true", help="spec 9.3: at most 3 in total")
    args = parser.parse_args(argv)
    disable_power_throttling()  # Windows "efficiency mode" slows every step 3-fold (telemetry_ml.host)
    return int(args.func(args))


if __name__ == "__main__":
    sys.exit(main())
