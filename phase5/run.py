"""One local Phase 5 entrypoint: evaluate features and read MLflow locally."""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import platform
import sys
from pathlib import Path

os.environ.setdefault("MLFLOW_DISABLE_AGENT_HINT", "1")
os.environ.setdefault("MLFLOW_ALLOW_FILE_STORE", "true")

from phase5.evaluation import build_detection_artifact, evaluate  # noqa: E402
from phase5.features import FEATURE_VERSION, load_feature_rows  # noqa: E402
from phase5.labels import load_runs, split_runs  # noqa: E402


def _sha256(path: str) -> str:
    digest = hashlib.sha256()
    with open(path, "rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _tracking_uri(directory: str) -> str:
    return Path(directory).resolve().as_uri()


def _log_mlflow(
    summary: dict,
    mlflow_dir: str,
    feature_path: str,
    source_db: str,
) -> str:
    import mlflow
    import numpy
    import sklearn

    mlflow.set_tracking_uri(_tracking_uri(mlflow_dir))
    mlflow.set_experiment("phase5-evaluation")
    with mlflow.start_run(run_name="baseline-vs-isolation-forest") as run:
        mlflow.log_params(
            {
                "feature_version": FEATURE_VERSION,
                "source_db": source_db,
                "seed": summary["seed"],
                "calibration_quantile": summary["calibration_quantile"],
                "feature_file_sha256": _sha256(feature_path),
                "split_fingerprint": summary["split_fingerprint"],
                "train_runs": len(summary["split"]["train"]),
                "calibration_runs": len(summary["split"]["calibration"]),
                "test_runs": len(summary["split"]["test"]),
                "sklearn_version": sklearn.__version__,
                "numpy_version": numpy.__version__,
                "mlflow_version": mlflow.__version__,
                "python_version": platform.python_version(),
            }
        )
        metrics = {}
        for model_name, model in summary["models"].items():
            for scenario, values in model["scenarios"].items():
                for metric in ("precision", "recall", "f1", "fpr", "tp", "fp", "fn", "tn"):
                    value = values.get(metric)
                    if isinstance(value, (int, float)):
                        metrics[f"{model_name}.{scenario}.{metric}"] = float(value)
                tta = values.get("event_time_delay_s", {}).get("median")
                if isinstance(tta, (int, float)):
                    metrics[f"{model_name}.{scenario}.event_time_delay_median_s"] = float(tta)
        mlflow.log_metrics(metrics)
        mlflow.log_text(json.dumps(summary, indent=2, sort_keys=True), "evaluation.json")
        mlflow.log_text(
            json.dumps(summary["split"], indent=2, sort_keys=True), "split.json"
        )
        return run.info.run_id


def _print_summary(summary: dict) -> None:
    print(json.dumps(summary, indent=2, sort_keys=True, default=str), flush=True)


def evaluate_command(args: argparse.Namespace) -> int:
    rows = load_feature_rows(args.features)
    runs = load_runs(args.labels)
    split = split_runs(runs, args.baseline_train, args.baseline_calibration)
    summary = evaluate(rows, runs, split, seed=args.seed, calibration_quantile=args.calibration_quantile)
    detection_artifact = build_detection_artifact(
        rows,
        summary["models"]["baseline_rule"]["params"],
        scored_windows=summary["coverage"]["scored_windows"],
    )
    detection_artifact["feature_file_sha256"] = _sha256(args.features)
    summary["per_window_detections"] = detection_artifact
    run_id = _log_mlflow(summary, args.mlflow_dir, args.features, args.source_db)
    summary["mlflow_run_id"] = run_id
    if args.out:
        Path(args.out).parent.mkdir(parents=True, exist_ok=True)
        Path(args.out).write_text(
            json.dumps(summary, indent=2, sort_keys=True, default=str) + "\n",
            encoding="utf-8",
        )
    if args.detections_out:
        Path(args.detections_out).parent.mkdir(parents=True, exist_ok=True)
        Path(args.detections_out).write_text(
            json.dumps(detection_artifact, indent=2, sort_keys=True, default=str) + "\n",
            encoding="utf-8",
        )
    _print_summary(summary)
    return 0


def mlflow_readback_command(args: argparse.Namespace) -> int:
    import mlflow

    mlflow.set_tracking_uri(_tracking_uri(args.mlflow_dir))
    runs = mlflow.search_runs(
        experiment_names=["phase5-evaluation"], output_format="list"
    )
    output = []
    for run in runs:
        output.append(
            {
                "run_id": run.info.run_id,
                "status": run.info.status,
                "params": dict(run.data.params),
                "metrics": dict(run.data.metrics),
            }
        )
    print(json.dumps(output, indent=2, sort_keys=True), flush=True)
    return 0 if output else 1


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="command", required=True)

    evaluate_parser = sub.add_parser("evaluate")
    evaluate_parser.add_argument("--features", required=True)
    evaluate_parser.add_argument("--labels", required=True)
    evaluate_parser.add_argument("--mlflow-dir", default="phase5/mlruns")
    evaluate_parser.add_argument("--source-db", default="phase5")
    evaluate_parser.add_argument("--out", default="")
    evaluate_parser.add_argument("--detections-out", default="")
    evaluate_parser.add_argument("--seed", type=int, default=42)
    evaluate_parser.add_argument("--calibration-quantile", type=float, default=0.05)
    evaluate_parser.add_argument("--baseline-train", type=int, default=4)
    evaluate_parser.add_argument("--baseline-calibration", type=int, default=2)
    evaluate_parser.set_defaults(func=evaluate_command)

    readback = sub.add_parser("mlflow-readback")
    readback.add_argument("--mlflow-dir", default="phase5/mlruns")
    readback.set_defaults(func=mlflow_readback_command)

    args = parser.parse_args(argv)
    try:
        return args.func(args)
    except (ValueError, RuntimeError) as exc:
        print(f"phase5 failed: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
