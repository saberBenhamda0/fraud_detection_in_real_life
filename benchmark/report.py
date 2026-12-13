"""Reconcile confirmed transactions and report raw latency statistics."""

from argparse import ArgumentParser
from collections import Counter
import csv
from datetime import datetime
import json
from pathlib import Path
import re
import sqlite3

from benchmark.campaign import (
    ATTEMPT, DELIVERIES, PARTITIONS, canonical, digest, load_campaign, monitor_database,
    partition_watermarks, read_json, read_rows, write_json,
)
from benchmark.monitor_store import DEADLINE_US, RULE


EXPERIMENTAL_COLUMNS = (
    "technical_status", "expected", "received_expected", "expected_with_valid_latency", "coverage_percent",
    "latency_coverage_percent", "experimental_eligible", "comparison_eligible", "exclusion_reasons",
    "comparison_exclusion_reasons", "threshold_conclusive", "threshold_status",
)
LATENCY_COLUMNS = (
    "count", "min_us", "p50_us", "p95_us", "mean_us", "max_us", "over_5s", "at_most_5s", "over_5s_percent",
)


def percentage(numerator, denominator):
    return 100 * numerator / denominator if denominator else None


def distribution(values):
    """Integer microseconds and nearest-rank P50/P95 without interpolation."""
    ordered = sorted(values)
    count = len(ordered)
    total = sum(ordered)
    return {
        "count": count, "min_us": ordered[0] if count else None,
        "p50_us": ordered[(50 * count - 1) // 100] if count else None,
        "p95_us": ordered[(95 * count - 1) // 100] if count else None,
        "mean_us": total / count if count else None, "max_us": ordered[-1] if count else None,
        "sum_us": total,
    }


def latency_statistics(values):
    amount_over = sum(value > DEADLINE_US for value in values)
    return {
        **distribution(values), "over_5s": amount_over, "at_most_5s": len(values) - amount_over,
        "over_5s_percent": percentage(amount_over, len(values)),
    }


def read_confirmations(campaign, manifest, truth, *, allow_interrupted_journal=False):
    path = campaign / DELIVERIES
    recorded_hash = manifest["confirmed_sha256"]
    if not path.exists():
        if recorded_hash is not None or manifest["status"] in {"complete", "missing_alerts"}:
            raise ValueError("the confirmation journal is missing")
        if (campaign / ATTEMPT).exists() and manifest["status"] in {"prepared", "running"} and not allow_interrupted_journal:
            raise ValueError("confirm the interrupted replay has stopped with --allow-interrupted-journal")
        return {}
    if recorded_hash:
        if digest(path) != recorded_hash:
            raise ValueError("confirmation journal SHA-256 does not match the manifest")
    elif not allow_interrupted_journal:
        raise ValueError("confirmation journal is unsealed; explicitly confirm the replay process has stopped")

    confirmed = {}
    offsets = set()
    run_id = manifest["run_id"]
    expected_probes = {f"readiness-{run_id}-{partition}": partition for partition in range(PARTITIONS)}
    for row in read_rows(path):
        transaction_id, stage, phase = row["transaction_id"], row["stage"], row["phase"]
        offset = (row["topic"], row["partition"], row["offset"])
        sent = row["sent_at"]
        if (row["run_id"] != run_id or transaction_id in confirmed or offset in offsets
                or row["topic"] != manifest["kafka"]["transactions_topic"]
                or type(row["partition"]) is not int or not 0 <= row["partition"] < PARTITIONS
                or type(row["offset"]) is not int or row["offset"] < 0
                or not re.fullmatch(r"\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d\.\d{6}Z", sent)):
            raise ValueError(f"incompatible Kafka confirmation for {transaction_id!r}")
        datetime.fromisoformat(sent)
        if stage == "probe":
            if phase != "warmup" or expected_probes.get(transaction_id) != row["partition"]:
                raise ValueError(f"unexpected readiness probe {transaction_id}")
        elif transaction_id not in truth or phase != stage or truth[transaction_id]["phase"] != phase:
            raise ValueError(f"Kafka confirmation does not match the frozen plan for {transaction_id}")
        confirmed[transaction_id] = row
        offsets.add(offset)
    if recorded_hash:
        counts = Counter(row["stage"] for row in confirmed.values())
        if counts != Counter({stage: data["confirmed"] for stage, data in manifest["publication"].items()}):
            raise ValueError("manifest publication counts differ from the confirmation journal")
        if manifest["status"] in {"complete", "missing_alerts"} and any(
            counts[phase] != manifest["planned"][phase]["transactions"] for phase in ("warmup", "measure")
        ):
            raise ValueError("a finalized replay must confirm all planned transactions")
    return confirmed


def read_monitor(database, manifest):
    with monitor_database(database, manifest) as db:
        current = {(row["topic"], row["partition"]): row["next_offset"] for row in partition_watermarks(db)}
        drain = manifest["drain"]
        cutoff = current if drain is None else {
            (row["topic"], row["partition"]): row["next_offset"] for row in drain["monitor_offsets"]
        }
        if current.keys() != cutoff.keys() or any(not 0 <= limit <= current[key] for key, limit in cutoff.items()):
            raise ValueError("monitor ledger is older than the recorded drain boundary or has changed partitions")

        def inside(row):
            return row["offset_id"] < cutoff[(row["topic"], row["partition_id"])]

        rows = [dict(row) for row in db.execute("SELECT * FROM kafka_messages ORDER BY topic, partition_id, offset_id")
                if inside(row)]
        if drain is not None:
            saved = {(row["topic"], row["partition"], row["offset"]): row["count"] for row in drain["kafka_replays"]}
            for row in rows:
                position = (row["topic"], row["partition_id"], row["offset_id"])
                row["replay_count"] = saved.get(position, 0)
        anomalies = [dict(row) for row in db.execute("SELECT * FROM anomalies ORDER BY topic, partition_id, offset_id, reason")
                     if inside(row)]
    return rows, anomalies


def classify_engine(engine, manifest, result):
    """Derive scientific eligibility from counts and identities in the individual report."""
    technical_status = manifest["status"]
    expected = result["expected"]
    received = result["received_expected"]
    without_latency = result["expected_without_valid_latency"]
    valid_expected = expected - len(without_latency)
    if not 0 <= valid_expected <= received <= expected or valid_expected > result["latency"]["count"]:
        raise ValueError(f"inconsistent detection or latency counts for {engine}")
    checks = (
        (technical_status != "complete", "technical_status_not_complete"),
        (engine not in manifest["engines"], "engine_not_selected"),
        (expected == 0, "no_expected_alerts"),
        (received != expected, "missing_expected_alerts"),
        (valid_expected != expected, "missing_valid_latency"),
        (result["latency"]["count"] == 0, "no_valid_measurements"),
        (bool(result["unexpected"]), "unexpected_alerts"),
        (bool(result["alerts_for_unconfirmed_transactions"]), "unconfirmed_input_alerts"),
        (bool(set(result.get("sent_at_mismatch_alerts", ())) & set(without_latency)), "sent_at_mismatch"),
    )
    reasons = [reason for fails, reason in checks if fails]
    if technical_status in {"invalid", "interrupted"}:
        threshold = "invalid_campaign"
    elif result["latency"]["count"] == 0:
        threshold = "no_data"
    elif reasons:
        threshold = "insufficient_coverage_or_quality"
    elif result["latency"]["over_5s"]:
        threshold = "exceedances"
    else:
        threshold = "all_valid_samples_at_most_5s"
    return {
        "technical_status": technical_status, "expected_with_valid_latency": valid_expected,
        "experimental_eligible": not reasons, "exclusion_reasons": reasons,
        "threshold_conclusive": not reasons, "threshold_status": threshold,
    }


def classify_comparison(mode, engines):
    """A simultaneous repetition must supply eligible samples from both engines."""
    incomplete_pairing = False
    if mode == "simultaneous":
        if set(engines) != {"spark", "flink"}:
            raise ValueError("simultaneous comparison requires Spark and Flink reports")
        spark, flink = (engines[name] for name in ("spark", "flink"))
        incomplete_pairing = (
            spark["samples_us"].keys() != flink["samples_us"].keys()
            or spark["expected"] != flink["expected"]
        )
    for name, result in engines.items():
        reasons = list(result["exclusion_reasons"])
        if mode == "simultaneous":
            reasons.extend(f"other_engine_ineligible:{other}"
                           for other, item in engines.items() if other != name and not item["experimental_eligible"])
            if incomplete_pairing:
                reasons.append("incomplete_pairing")
        result.update(comparison_eligible=not reasons, comparison_exclusion_reasons=reasons)


def assess_engine(engine, manifest, truth, confirmed, messages):
    expected = {txid for txid, row in truth.items()
                if row["phase"] == "measure" and row["expected"] and txid in confirmed}
    seen = set()
    unexpected = set()
    unconfirmed = set()
    invalid_ids = set()
    sent_at_mismatches = set()
    invalid_metadata = duplicates = replays = unattributed = 0
    samples = {}
    for row in messages:
        if row["engine"] != engine or row["scope"] == "other":
            continue
        txid = row["transaction_id"]
        planned = truth.get(txid)
        delivery = confirmed.get(txid)
        if ((planned and planned["phase"] == "warmup") or (delivery and delivery["phase"] == "warmup")
                or (not planned and row["phase"] == "warmup")):
            continue
        if row["scope"] != "current" or row["rule"] != RULE or not txid:
            unattributed += 1
            continue
        if planned is None and row["phase"] != "measure":
            unattributed += 1
            continue

        duplicates += row["duplicate"]
        replays += row["replay_count"]
        metadata_valid = (not row["invalid"] and row["phase"] == "measure"
                          and (delivery is None or row["sent_at"] == delivery["sent_at"]))
        if delivery is not None and row["sent_at"] is not None and row["sent_at"] != delivery["sent_at"]:
            sent_at_mismatches.add(txid)
        if not metadata_valid:
            invalid_metadata += 1
            invalid_ids.add(txid)

        if txid in expected:
            seen.add(txid)
        elif planned is not None and delivery is None:
            unconfirmed.add(txid)
        else:
            unexpected.add(txid)
        if delivery is not None and metadata_valid and row["latency_us"] is not None:
            if txid in samples or type(row["latency_us"]) is not int or row["latency_us"] < 0:
                raise ValueError(f"invalid or duplicate measurement row for {engine}/{txid}")
            samples[txid] = row["latency_us"]

    missing = expected - seen
    without_latency = expected - samples.keys()
    result = {
        "engine": engine, "expected": len(expected), "received_expected": len(seen),
        "missing": sorted(missing), "expected_without_valid_latency": sorted(without_latency),
        "unexpected": sorted(unexpected), "alerts_for_unconfirmed_transactions": sorted(unconfirmed),
        "invalid_metadata_messages": invalid_metadata, "invalid_metadata_alerts": sorted(invalid_ids),
        "unattributed_or_unclassified_messages": unattributed,
        "duplicates": duplicates, "kafka_replays": replays,
        "coverage_percent": percentage(len(seen), len(expected)),
        "recall_percent": percentage(len(seen), len(expected)),
        "precision_percent": percentage(len(seen), len(seen) + len(unexpected)),
        "latency_coverage_percent": percentage(len(expected & samples.keys()), len(expected)),
        "sent_at_mismatch_alerts": sorted(sent_at_mismatches),
        "latency": latency_statistics(list(samples.values())), "samples_us": samples,
    }
    return {**result, **classify_engine(engine, manifest, result)}


def paired_spark_flink(truth, engine_reports):
    spark = engine_reports["spark"]["samples_us"]
    flink = engine_reports["flink"]["samples_us"]
    ids = sorted(txid for txid in spark.keys() & flink.keys() if truth[txid]["expected"])
    pairs = [{"transaction_id": txid, "spark_us": spark[txid], "flink_us": flink[txid],
              "spark_minus_flink_us": spark[txid] - flink[txid]} for txid in ids]
    differences = [pair["spark_minus_flink_us"] for pair in pairs]
    expected = engine_reports["spark"]["expected"]
    return {
        "count": len(pairs), "expected": expected, "unpaired": expected - len(pairs),
        "paired_coverage_percent": percentage(len(pairs), expected),
        "comparison_eligible": all(row["comparison_eligible"] for row in engine_reports.values()),
        "comparison_exclusion_reasons": sorted({
            reason for row in engine_reports.values() for reason in row["comparison_exclusion_reasons"]
        }),
        "spark": distribution([p["spark_us"] for p in pairs]),
        "flink": distribution([p["flink_us"] for p in pairs]), "spark_minus_flink": distribution(differences),
        "spark_faster_percent": percentage(sum(delta < 0 for delta in differences), len(pairs)),
        "flink_faster_percent": percentage(sum(delta > 0 for delta in differences), len(pairs)),
        "equal_percent": percentage(sum(delta == 0 for delta in differences), len(pairs)), "pairs": pairs,
    }


def assemble(manifest, truth, confirmed, messages, anomalies):
    engines = {engine: assess_engine(engine, manifest, truth, confirmed, messages) for engine in manifest["engines"]}
    classify_comparison(manifest["mode"], engines)
    events = {(row["topic"], row["partition_id"], row["offset_id"]): row for row in messages}
    anomaly_counts = Counter()
    for entry in anomalies:
        identity = (entry["topic"], entry["partition_id"], entry["offset_id"])
        row = events[identity]
        txid = row["transaction_id"]
        phase = truth[txid]["phase"] if txid in truth else confirmed.get(txid, row)["phase"]
        bucket = phase if row["scope"] == "current" and phase is not None else "unclassified_or_other"
        anomaly_counts[bucket, row["engine"], entry["reason"]] += 1
    return {
        "report_version": 1, "manifest": manifest,
        "confirmed_by_stage": dict(Counter(row["stage"] for row in confirmed.values())),
        "engines": engines, "paired": paired_spark_flink(truth, engines) if manifest["mode"] == "simultaneous" else None,
        "anomalies": [{"scope": scope, "engine": engine, "reason": reason, "count": count}
                      for (scope, engine, reason), count in sorted(anomaly_counts.items())],
        "transport": {
            scope: {"messages": sum(row["scope"] == scope for row in messages),
                    "kafka_replays": sum(row["replay_count"] for row in messages if row["scope"] == scope)}
            for scope in ("current", "other", "unattributed")
        },
    }


def run_report(campaign, database, *, allow_interrupted_journal=False, observations=None):
    manifest, _, truth_rows, _ = load_campaign(campaign)
    if allow_interrupted_journal and manifest["status"] in {"prepared", "running"} and (campaign / ATTEMPT).exists():
        manifest.update(status="interrupted", end_reason="unsealed_replay_confirmations")
    truth = {row["transaction_id"]: row for row in truth_rows}
    confirmed = read_confirmations(campaign, manifest, truth, allow_interrupted_journal=allow_interrupted_journal)
    if observations is not None:
        if not isinstance(observations, dict) or not observations.keys() <= manifest["observations"].keys():
            raise ValueError("unknown observation fields")
        manifest["observations"].update(observations)
    rows, anomalies = read_monitor(database, manifest)
    return assemble(manifest, truth, confirmed, rows, anomalies)



def comparison_key(manifest):
    kafka = manifest["kafka"]
    return {
        "protocol": "simultaneous" if manifest["mode"] == "simultaneous" else "sequential",
        "inputs": manifest["inputs"], "workload": manifest["workload"], "versions": manifest["versions"],
        "revision": manifest["revision"], "spark": manifest["spark"], "flink": manifest["flink"],
        "kafka": {key: value for key, value in kafka.items() if key not in {"monitor_group", "cluster_id"}},
        "allocated_resources": manifest["allocated_resources"], "observability": manifest["observability"],
        "drain_seconds": manifest["drain_seconds"], "hardware": manifest["observations"]["hardware"],
    }


def mean_available(values):
    known = [value for value in values if value is not None]
    return sum(known) / len(known) if known else None


def aggregate_engine(name, group, repetitions):
    rows = [row for row in repetitions if row["engine"] == name]
    included = [row for row in rows if row["comparison_eligible"]]
    engines = {report["manifest"]["run_id"]: report["engines"][name]
               for report in group if name in report["engines"]}
    samples = [value for row in included for value in engines[row["run_id"]]["samples_us"].values()]
    eligible_count = len(included)
    return {
        "total_runs": len(rows),
        "complete_runs": sum(row["technical_status"] == "complete" for row in rows),
        "individually_eligible_runs": sum(row["experimental_eligible"] for row in rows),
        "eligible_runs": eligible_count, "excluded_run_count": len(rows) - eligible_count,
        "included_run_ids": [row["run_id"] for row in included],
        "runs_with_latency": eligible_count, "minimum_repetitions_met": eligible_count >= 3,
        "mean_of_run_p50_us": mean_available(row["latency"]["p50_us"] for row in included),
        "mean_of_run_p95_us": mean_available(row["latency"]["p95_us"] for row in included),
        "mean_of_run_latency_us": mean_available(row["latency"]["mean_us"] for row in included),
        "mean_of_run_over_5s_percent": mean_available(row["latency"]["over_5s_percent"] for row in included),
        "mean_of_run_coverage_percent": mean_available(row["coverage_percent"] for row in included),
        "mean_of_run_confirmed_tps": mean_available(row["confirmed_tps"] for row in included),
        "pooled_raw_latency": latency_statistics(samples),
        "excluded_runs": [
            {"run_id": row["run_id"], "status": row["status"], "reason": row["end_reason"],
             "exclusion_reasons": row["comparison_exclusion_reasons"]}
            for row in rows if not row["comparison_eligible"]
        ],
    }


def compare_reports(reports):
    groups = {}
    seen = set()
    for report in reports:
        manifest = report["manifest"]
        run_id = manifest["run_id"]
        if report["report_version"] != 1 or run_id in seen:
            raise ValueError(f"unsupported report version or duplicate campaign: {run_id}")
        if (set(report["engines"]) != set(manifest["engines"])
                or any(engine["latency"] != latency_statistics(list(engine["samples_us"].values()))
                       for engine in report["engines"].values())):
            raise ValueError(f"incompatible statistical report for {run_id}")
        engines = {name: {**data, **classify_engine(name, manifest, data)} for name, data in report["engines"].items()}
        classify_comparison(manifest["mode"], engines)
        seen.add(run_id)
        groups.setdefault(canonical(comparison_key(manifest)), []).append({**report, "engines": engines})

    comparison = []
    for key, group in sorted(groups.items()):
        repetitions = set()
        results = []
        for report in sorted(group, key=lambda row: (row["manifest"]["mode"], row["manifest"]["repetition"])):
            manifest = report["manifest"]
            repetition = (manifest["mode"], manifest["repetition"])
            if repetition in repetitions:
                raise ValueError(f"duplicate repetition for mode {repetition[0]}: {repetition[1]}")
            repetitions.add(repetition)
            for name, engine in report["engines"].items():
                results.append({
                    "run_id": manifest["run_id"], "mode": manifest["mode"], "repetition": manifest["repetition"],
                    "status": manifest["status"], "end_reason": manifest["end_reason"], "engine": name,
                    "confirmed_tps": manifest["publication"].get("measure", {}).get("confirmed_tps"),
                    **{key: engine[key] for key in EXPERIMENTAL_COLUMNS}, "latency": engine["latency"],
                })
        aggregates = {name: aggregate_engine(name, group, results) for name in sorted({row["engine"] for row in results})}
        configuration = json.loads(key)
        delta = None
        if configuration["protocol"] == "sequential" and aggregates.keys() == {"spark", "flink"}:
            spark, flink = (aggregates[name]["mean_of_run_p95_us"] for name in ("spark", "flink"))
            if spark is not None and flink is not None:
                delta = spark - flink
        expected_engines = {"spark", "flink"}
        nominal_met = expected_engines == aggregates.keys() and all(
            row["minimum_repetitions_met"] for row in aggregates.values()
        )
        comparison.append({"configuration": configuration, "repetitions": results, "aggregates": aggregates,
                           "nominal_protocol_met": nominal_met,
                           "sequential_spark_minus_flink_mean_run_p95_us": delta})
    return {"report_version": 1, "configurations": comparison}


def number(value):
    if value is None:
        return "n/d"
    return str(value) if isinstance(value, int) else f"{value:.6f}"


def write_csv(path, columns, rows):
    with path.open("x", encoding="utf-8", newline="") as stream:
        writer = csv.writer(stream)
        writer.writerow(columns)
        writer.writerows(rows)


def csv_values(data, columns):
    return tuple(json.dumps(data[key]) if isinstance(data[key], list) else data[key] for key in columns)


def quality_description(row):
    individual = ", ".join(row["exclusion_reasons"]) or "aucun"
    comparison = ", ".join(row["comparison_exclusion_reasons"]) or "aucun"
    return (f"Éligibilité individuelle **{'oui' if row['experimental_eligible'] else 'non'}** · "
            f"Motifs individuels **{individual}** · "
            f"Comparaison principale **{'oui' if row['comparison_eligible'] else 'non'}** · "
            f"Motifs de comparaison **{comparison}** · "
            f"Statut du seuil **{row['threshold_status']}** "
            f"({'concluant' if row['threshold_conclusive'] else 'non concluant'}).")


def write_run(output, report):
    output.mkdir(parents=True)
    write_json(output / "report.json", report)
    manifest = report["manifest"]
    summaries = []
    detection_columns = ("precision_percent", "recall_percent", "invalid_metadata_messages", "duplicates", "kafka_replays")
    pair_columns = ("count", "expected", "unpaired", "paired_coverage_percent", "comparison_eligible")
    pair = report["paired"]
    pair_values = tuple(pair[key] for key in pair_columns) if pair is not None else (None,) * len(pair_columns)
    for engine in report["engines"].values():
        summaries.append((
            manifest["run_id"], manifest["mode"], manifest["repetition"], manifest["status"], engine["engine"],
            manifest["publication"].get("measure", {}).get("confirmed_tps"),
            len(engine["missing"]), len(engine["unexpected"]), len(engine["expected_without_valid_latency"]),
            len(engine["alerts_for_unconfirmed_transactions"]), *csv_values(engine, detection_columns),
            *csv_values(engine, EXPERIMENTAL_COLUMNS), *csv_values(engine["latency"], LATENCY_COLUMNS), *pair_values,
        ))
    columns = ("run_id", "mode", "repetition", "status", "engine", "confirmed_tps", "missing", "unexpected",
               "expected_without_valid_latency", "alerts_for_unconfirmed_transactions", *detection_columns,
               *EXPERIMENTAL_COLUMNS, *LATENCY_COLUMNS,
               "paired_count", "paired_expected", "unpaired_count", "paired_coverage_percent", "paired_comparison_eligible")
    write_csv(output / "summary.csv", columns, summaries)
    write_csv(output / "latencies.csv", ("engine", "transaction_id", "latency_us"), (
        (engine, txid, latency) for engine, data in report["engines"].items()
        for txid, latency in sorted(data["samples_us"].items())
    ))
    if report["paired"] is not None:
        pair_fields = ("transaction_id", "spark_us", "flink_us", "spark_minus_flink_us")
        write_csv(output / "paired.csv", pair_fields,
                  (tuple(pair[key] for key in pair_fields) for pair in report["paired"]["pairs"]))

    lines = [f"# Risky Merchant — {manifest['run_id']}", "",
             f"Mode **{manifest['mode']}** · Répétition **{manifest['repetition']}** · État technique **{manifest['status']}**",
             "", f"Fin de campagne **{manifest['end_reason'] or 'n/d'}**", "",
             f"Dataset **{manifest['inputs']['dataset_sha256']}** · Watchlist **{manifest['inputs']['watchlist_sha256']}**", "",
             f"Transactions/s demandées **{manifest['workload']['requested_tps']}** · confirmées en mesure "
             f"**{number(manifest['publication'].get('measure', {}).get('confirmed_tps'))}**", "",
             "| Moteur | Attendues | Reçues | Manquantes | Inattendues | Couverture détection % | Valides | P50 µs | P95 µs | Max µs | > 5 s |",
             "|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|"]
    for engine in report["engines"].values():
        stats = engine["latency"]
        fields = (engine["engine"], engine["expected"], engine["received_expected"], len(engine["missing"]),
                  len(engine["unexpected"]), number(engine["coverage_percent"]), stats["count"], number(stats["p50_us"]),
                  number(stats["p95_us"]), number(stats["max_us"]), number(stats["over_5s"]))
        lines.append("| " + " | ".join(map(str, fields)) + " |")
    lines.extend(("", "| Moteur | Min µs | Moyenne µs | ≤ 5 s | > 5 s % | Couverture latence % |",
                  "|---|---:|---:|---:|---:|---:|"))
    for engine in report["engines"].values():
        stats = engine["latency"]
        values = (stats["min_us"], stats["mean_us"], stats["at_most_5s"], stats["over_5s_percent"],
                  engine["latency_coverage_percent"])
        lines.append("| " + " | ".join((engine["engine"], *(number(value) for value in values))) + " |")
    if report["paired"] is not None:
        pair = report["paired"]
        interpretation = "Éligible" if pair["comparison_eligible"] else "Descriptive, non concluante"
        lines.extend(("", f"**{pair['count']}** transactions appariées sur **{pair['expected']}** attendues · "
                      f"**{pair['unpaired']}** non appariées · Couverture appariée **{number(pair['paired_coverage_percent'])} %**.",
                      f"Comparaison appariée **{interpretation}**. "
                      f"Médiane Spark moins Flink **{number(pair['spark_minus_flink']['p50_us'])} µs**."))
    lines.extend(("", "## Qualité et limites", ""))
    for engine in report["engines"].values():
        lines.append(f"- **{engine['engine']}** · {quality_description(engine)} "
                     f"Anomalies de métadonnées **{engine['invalid_metadata_messages']}** · "
                     f"Doublons **{engine['duplicates']}** · Relectures **{engine['kafka_replays']}**.")
    lines.extend(("", "Les percentiles utilisent le rang le plus proche, sans interpolation. "
                  "Les statistiques concernent la phase de mesure des transactions confirmées. "
                  "Les latences absentes n'entrent pas dans les calculs.",
                  "", "Un broker KRaft, un trigger Spark et un intervalle de checkpoint Flink caractérisent cette configuration. "
                  "La conclusion se limite à Risky Merchant et à la charge effectivement confirmée.",
                  "", "Consulter report.json pour la configuration, les erreurs, les anomalies et les observations matérielles."))
    (output / "report.md").write_text("\n".join(lines) + "\n", encoding="utf-8")


def write_comparison(output, report):
    output.mkdir(parents=True)
    write_json(output / "comparison.json", report)
    repetitions = []
    aggregates = []
    lines = ["# Comparaison des répétitions Risky Merchant", "",
             "Les agrégats utilisent les répétitions éligibles à la comparaison principale.",
             "Chaque répétition reste visible, avec ses statistiques et ses motifs d'exclusion.",
             "La moyenne des P95 par répétition et le P95 des mesures brutes regroupées sont affichés séparément.", ""]
    aggregate_fields = (
        "runs_with_latency", "mean_of_run_p95_us", "complete_runs", "minimum_repetitions_met",
        "total_runs", "individually_eligible_runs", "eligible_runs", "excluded_run_count",
        "mean_of_run_p50_us", "mean_of_run_latency_us", "mean_of_run_over_5s_percent",
        "mean_of_run_coverage_percent", "mean_of_run_confirmed_tps",
    )
    for index, group in enumerate(report["configurations"], 1):
        config = group["configuration"]
        status = ("Minimum de trois répétitions éligibles par moteur atteint."
                  if group["nominal_protocol_met"] else
                  "Protocole nominal non satisfait. Les agrégats sont provisoires.")
        lines.extend((
            f"## Configuration {index} · {config['protocol']} · {config['workload']['requested_tps']} TPS demandées", "",
            status, "",
            "| Run | Moteur | Rép. | État technique | TPS confirmées | Attendues | Reçues | Valides | Détection % | Latence % | P50 µs | P95 µs | Moyenne µs | Max µs | > 5 s observés |",
            "|---|---|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|",
        ))
        for row in group["repetitions"]:
            stats = row["latency"]
            repetitions.append((index, row["run_id"], row["engine"], row["repetition"], row["status"],
                                row["end_reason"], row["confirmed_tps"], *csv_values(row, EXPERIMENTAL_COLUMNS),
                                *csv_values(stats, LATENCY_COLUMNS)))
            values = (row["confirmed_tps"], row["expected"], row["received_expected"], stats["count"],
                      row["coverage_percent"], row["latency_coverage_percent"], stats["p50_us"], stats["p95_us"],
                      stats["mean_us"], stats["max_us"], stats["over_5s"])
            cells = (row["run_id"], row["engine"], str(row["repetition"]), row["technical_status"],
                     *(number(value) for value in values))
            lines.append("| " + " | ".join(cells) + " |")
        lines.append("")
        for row in group["repetitions"]:
            lines.append(f"- **{row['run_id']} / {row['engine']}** · {quality_description(row)} "
                         f"Fin de campagne **{row['end_reason'] or 'n/d'}**.")
        lines.extend(("", "| Moteur | Total | Complètes | Éligibles comparaison | Exclues | Moyenne des P50 µs | Moyenne des P95 µs | P95 regroupé µs |",
                      "|---|---:|---:|---:|---:|---:|---:|---:|"))
        for engine, row in group["aggregates"].items():
            pooled = row["pooled_raw_latency"]
            aggregates.append((index, engine, *csv_values(row, aggregate_fields), *csv_values(pooled, LATENCY_COLUMNS),
                               group["nominal_protocol_met"]))
            values = (row["total_runs"], row["complete_runs"], row["eligible_runs"], row["excluded_run_count"],
                      row["mean_of_run_p50_us"], row["mean_of_run_p95_us"], pooled["p95_us"])
            lines.append("| " + " | ".join((engine, *(number(value) for value in values))) + " |")
        delta = group["sequential_spark_minus_flink_mean_run_p95_us"]
        if delta is not None:
            label = "Écart séquentiel" if group["nominal_protocol_met"] else "Écart séquentiel provisoire"
            lines.extend(("", f"{label} de la moyenne des P95, Spark moins Flink **{number(delta)} µs**."))
        lines.append("")
    write_csv(output / "repetitions.csv", ("configuration", "run_id", "engine", "repetition", "status", "end_reason",
                                         "confirmed_tps", *EXPERIMENTAL_COLUMNS, *LATENCY_COLUMNS), repetitions)
    write_csv(output / "aggregates.csv", ("configuration", "engine", *aggregate_fields,
                                         *(f"pooled_raw_{key}" for key in LATENCY_COLUMNS), "nominal_protocol_met"),
              aggregates)
    (output / "comparison.md").write_text("\n".join(lines) + "\n", encoding="utf-8")


def main():
    parser = ArgumentParser(description=__doc__)
    subparsers = parser.add_subparsers(dest="command", required=True)
    individual = subparsers.add_parser("run")
    individual.add_argument("--campaign", type=Path, required=True)
    individual.add_argument("--database", type=Path, required=True)
    individual.add_argument("--output", type=Path, required=True)
    individual.add_argument("--observations", type=Path)
    individual.add_argument("--allow-interrupted-journal", action="store_true")
    compare = subparsers.add_parser("compare")
    compare.add_argument("--output", type=Path, required=True)
    compare.add_argument("reports", type=Path, nargs="+")
    args = parser.parse_args()
    try:
        if args.command == "run":
            report = run_report(
                args.campaign, args.database,
                allow_interrupted_journal=args.allow_interrupted_journal,
                observations=read_json(args.observations) if args.observations else None,
            )
            write_run(args.output, report)
        else:
            write_comparison(args.output, compare_reports([read_json(path) for path in args.reports]))
    except (OSError, sqlite3.Error, KeyError, TypeError, ValueError) as error:
        parser.exit(1, f"Report error: {error}\n")


if __name__ == "__main__":
    main()
