"""Rebuild the stage 8 tables, figures and discussion from the archived JSON."""
import argparse
import csv
import hashlib
import json
import math
import statistics
import zipfile
from collections import defaultdict
from pathlib import Path

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt


def samples(run):
    lookups = run["Lookups"]
    successes = sum(bytes(q["target"]).hex() in q["closest"] for q in lookups)
    if successes < .95 * len(lookups) or run["FullTables"] * 5 > run["N"]:
        raise ValueError("lookup success or table occupancy below acceptance criterion")
    rounds = run["Rounds"]
    if len(rounds) < 3:
        raise ValueError("missing baseline or readiness rounds")
    for previous, current in zip(rounds[-3:-1], rounds[-2:]):
        base = previous["Contacts"]
        if (base <= 0 or current["Total"] != run["N"]
                or current["Success"] < .95 * current["Total"]
                or abs(current["Contacts"] - base) > .1 * base):
            raise ValueError("network readiness not demonstrated")
    for q in lookups:
        target = bytes(q["target"]).hex()
        queried = [peer for step in q["trace"] for peer in step["queried"]]
        if (target in (q["initial_closest"] or []) or len(queried) != q["rpcs"]
                or not any(peer != target for peer in queried)):
            raise ValueError("invalid lookup trace")
    holders = {h["node_id"] for h in run["Replication"]["holders"]}
    if (len(holders) != 3 or run["StoppedHolder"] not in holders
            or not holders.issubset(run["Holders"])):
        raise ValueError("holder injection does not match stored replicas")
    transitions = [(e["from"], e["to"]) for e in run["Events"]]
    if (1, 2) not in transitions or ((0, 1) not in transitions[transitions.index((1, 2)):] and not any(run.get("Recovery", {}).get("ReserveID", []))):
        raise ValueError("missing degradation or rebuilt tunnel")
    if len(lookups) < 30 or len(run["WarmMessageMS"]) < 30:
        raise ValueError("incomplete lookup or message series")
    if not all(run[k] for k in ("CandidateFailure", "SeedLookup", "SeedValue",
                                "StoppedRelay", "StoppedHolder", "RelayRecovery", "HolderValue")):
        raise ValueError("incomplete failure scenarios")
    if "DetectionMS" in run:
        from datetime import datetime
        if [h["node_id"] for h in run["Replication"]["holders"]] != run["ClosestEligible"]:
            raise ValueError("holders differ from the orchestrator oracle")
        recovery = run["Recovery"]
        yield "failure_detection", "ms", [run["DetectionMS"]]
        if any(recovery["ReserveID"]):
            if "SelectionMS" in recovery:
                yield "reserve_selection", "ms", [recovery["SelectionMS"]]
                yield "reserve_ack", "ms", [recovery["AckMS"]]
            else:
                detected, selected, ack = [datetime.fromisoformat(recovery[k]) for k in ("Detected", "Selected", "Acknowledged")]
                yield "reserve_selection", "ms", [(selected-detected).total_seconds()*1000]
                yield "reserve_ack", "ms", [(ack-detected).total_seconds()*1000]
        yield "prepared_reserve_used", "0/1", [int(any(recovery["ReserveID"]))]
        useful = 4 * run["WarmPayloadBytes"]
        if not 0 < useful <= run["WarmFrameBytes"]:
            raise ValueError("invalid warm traffic counters")
        yield "overlay_overhead", "%", [100*(1-useful/run["WarmFrameBytes"])]
        for field in ("ColdConnectMS", "ColdPingMS", "WarmPingMS"):
            yield field, "ms", [run[field]]
    yield "convergence", "ms", [run["ConvergenceMS"]]
    yield "lookup", "ms", [q["duration_ms"] for q in lookups]
    yield "lookup_rpcs", "count", [q["rpcs"] for q in lookups]
    yield "lookup_iterations", "count", [q["iterations"] for q in lookups]
    yield "lookup_success", "% per run", [100 * successes / len(lookups)]
    yield "first_message", "ms", [run["FirstMessageMS"]]
    if "FirstAfterReconnectMS" in run:
        yield "first_after_reconnect", "ms", [run["FirstAfterReconnectMS"]]
        yield "lookup_initiators", "count", [len({q["initiator"] for q in lookups})]
    yield "warm_message", "ms", run["WarmMessageMS"]
    yield "build_after_failure", "ms", [run["BuildMS"]]
    yield "recovery", "ms", [run["RecoveryMS"]]
    yield "holder_read_success", "0/1", [int(run["HolderValue"])]
    yield "relay_delivery_success", "0/1", [int(run["RelayRecovery"])]


def read_series(root):
    manifest = json.loads((root / "manifest.json").read_bytes())
    series = defaultdict(list)
    for filename, field in (("raw.zip", "raw_sha256"), ("source.zip", "source_archive_sha256")):
        if field in manifest and hashlib.sha256((root / filename).read_bytes()).hexdigest() != manifest[field]:
            raise ValueError(f"incorrect SHA-256: {filename}")
    expected = {f"n{manifest['N']}-{scheme}-{rep}" for scheme in manifest["schemes"] for rep in range(5)}
    with zipfile.ZipFile(root / "raw.zip") as archive:
        for item in manifest["runs"]:
            run_id = item["id"]
            expected.remove(run_id)
            run = json.loads(archive.read(f"{run_id}/scenario.json"))
            if (run_id != f"n{run['N']}-{run['Scheme']}-{run['Repetition']}"
                    or run["K"] != manifest["k"] or run["ControlSeed"] != item["seed"]
                    or run["Started"] != item["start"] or run["Scheme"] != item["scheme"]):
                raise ValueError(f"{run_id}: inconsistent manifest")
            if "NodeReadyOrder" in run:
                if sorted(run["NodeReadyOrder"]) != list(range(run["N"])):
                    raise ValueError(f"{run_id}: incomplete listener readiness")
                tables = [json.loads(archive.read(f"{run_id}/ready-buckets-{i:02d}.json")) or []
                          for i in range(run["N"])]
                counts = [sum(len(bucket["contacts"]) for bucket in table) for table in tables]
                if sum(count >= run["N"]-1 for count in counts) != run["FullTables"]:
                    raise ValueError(f"{run_id}: inconsistent table occupancy")
                series[run["Scheme"], "contacts_per_node", "count"].extend(counts)
                series[run["Scheme"], "contacts_per_nonempty_bucket", "count"].extend(
                    len(bucket["contacts"]) for table in tables for bucket in table)
            for metric, unit, values in samples(run):
                series[run["Scheme"], metric, unit].extend(values)
    if expected:
        raise ValueError(f"missing runs: {sorted(expected)}")
    return series


def plot(series, out):
    fig, axes = plt.subplots(1, 2, figsize=(9, 4), layout="constrained")
    schemes = [s for s in ("star","ring","tree","multi-seed") if (s,"convergence","ms") in series]
    for ax, metric, title in zip(axes, ("convergence", "first_message"),
                                 ("Холодная сходимость", "Первая отправка с ACK")):
        for x, scheme in enumerate(schemes):
            values = series[scheme, metric, "ms"]
            ax.vlines(x, min(values), max(values), color="#637788", linewidth=1.5)
            ax.scatter([x + (i - 2) * 0.045 for i in range(5)], values, color="#126782")
            ax.hlines(statistics.median(values), x - .16, x + .16, color="#923813")
        ax.set(xticks=range(len(schemes)), xticklabels=schemes, ylabel="Время, мс", title=title,
               xlim=(-.5, len(schemes)-.5))
        ax.grid(axis="y", alpha=.2)
    fig.suptitle("Точки — запуски, вертикаль — размах, горизонталь — медиана")
    fig.savefig(out / "comparison.png", dpi=160)
    plt.close(fig)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("source", type=Path)
    parser.add_argument("output", type=Path)
    args = parser.parse_args()
    series = read_series(args.source)
    args.output.mkdir(parents=True, exist_ok=False)
    with (args.output / "summary.csv").open("w", newline="", encoding="utf-8") as file:
        writer = csv.writer(file)
        writer.writerow(["scheme", "metric", "unit", "n", "min", "max", "median", "mean", "p95"])
        for (scheme, metric, unit), values in sorted(series.items()):
            n = len(values)
            p95 = sorted(values)[math.ceil(.95 * n) - 1] if n >= 20 else ""
            writer.writerow([scheme, metric, unit, n, min(values), max(values),
                             statistics.median(values), statistics.mean(values), p95])
    manifest = json.loads((args.source/"manifest.json").read_bytes())
    size = manifest["N"]
    plot(series, args.output)
    paragraphs = ["# Экспериментальные результаты", ""]
    for scheme in manifest["schemes"]:
        def median(metric):
            return statistics.median(series[scheme, metric, "ms"])

        convergence = series[scheme, "convergence", "ms"]
        success = statistics.mean(series[scheme, "lookup_success", "% per run"])
        endpoint = "возврата SendMessage" if (scheme,"failure_detection","ms") in series else "ACK"
        paragraphs.extend([
            f"**{scheme}.** В пяти холодных запусках медиана сходимости составила "
            f"{median('convergence') / 1000:.3f} с (от {min(convergence)/1000:.3f} до "
            f"{max(convergence)/1000:.3f} с). Средняя доля найденных целей — {success:.2f}%. "
            f"Медиана lookup составила {median('lookup'):g} мс. Первая отправка вместе "
            f"с подготовкой пула заняла в медиане {median('first_message'):.3f} мс, "
            f"последующие — {median('warm_message'):.3f} мс. После пяти остановок "
            f"хранителя читатель получил требуемую версию во всех пяти случаях. После "
            f"пяти остановок ретранслятора доставка подтвердилась во всех пяти случаях, "
            f"медиана времени от начала повторной отправки до {endpoint} — {median('recovery'):g} мс.", ""])
        if "comparison_order" in manifest:
            reserves = sum(series[scheme, "prepared_reserve_used", "0/1"])
            overhead = statistics.median(series[scheme, "overlay_overhead", "%"])
            paragraphs.extend([
                f"Первое сообщение после закрытия соединений маршрута — {median('first_after_reconnect'):.3f} мс. "
                f"Подготовленный резерв обеспечил доставку в {reserves} из пяти отказов. "
                f"Медиана доли служебного трафика оверлея — {overhead:.1f}%.", ""])
    delta = (statistics.median(series["ring", "convergence", "ms"])
             - statistics.median(series["star", "convergence", "ms"]))
    order_note = ("Порядок схем чередовался, идентичности внутри повтора совпадали. "
                  "Пять повторов ограничивают точность сравнения." if "comparison_order" in manifest else
                  "Пять запусков каждой схемы и фиксированный порядок серий ограничивают вывод о преимуществе схемы.")
    paragraphs.extend([f"Разность медиан сходимости (ring минус star) — {delta:+g} мс. "
                       "Готовность проверялась раундами с двухсекундной паузой. "
                       f"{order_note} Измерения характеризуют эти {size} узлов на loopback. "
                       "Анонимность, масштабируемость и устойчивость к составным отказам не оценивались.",
                       "", "![Разброс времени по запускам](comparison.png)", ""])
    (args.output / "results.md").write_text("\n".join(paragraphs), encoding="utf-8")


if __name__ == "__main__":
    main()
