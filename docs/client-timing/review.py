"""Prepare and score a ten-case blinded comparison on a disposable single-worker pool."""
import argparse
import csv
import json
from pathlib import Path
import random
import secrets
from types import SimpleNamespace


ANSWERS = ("setup", "queue", "consumption", "unknown")
BASE = {"client_ms": "Caller wall", "server_ms": "Server elapsed", "queue_ms": "Queue",
        "preparation_ms": "Worker preparation", "execution_ms": "Execution", "engine_ms": "Engine"}
CLIENT = {"setup_ms": "Session setup", "submit_to_first_byte_ms": "Submit to first byte",
          "first_byte_to_first_result_ms": "First byte to first batch",
          "first_result_to_finish_ms": "First batch to finish"}


def capture(phase, delay):
    from direct import history, run_caller
    from queue_cases import POOL, measure_case

    if phase == "queue":
        return measure_case("queue", delay)["request"]
    options = SimpleNamespace(requests=1, callers=1, sessions="fresh", workload="lookup",
                              compute=POOL, trace=True, setup_delay_ms=delay if phase == "setup" else 0,
                              consume_delay_ms=delay if phase == "consumption" else 0)
    rows = run_caller(options, 0)
    history(rows)
    return rows[0]


def packet(path, cases, columns):
    with path.open("w", newline="") as handle:
        writer = csv.writer(handle)
        writer.writerow(["Case", *(f"{label} (ms)" for label in columns.values())])
        for case, row in cases.items():
            writer.writerow([case, *(round(row[k], 2) if row.get(k) is not None else "" for k in columns)])


def generate(directory, seed):
    directory.mkdir(parents=True, exist_ok=False)
    private = directory / "private"
    private.mkdir(mode=0o700)
    rng = random.Random(seed)
    phases = list(ANSWERS[:3]) * 3 + [rng.choice(ANSWERS[:3])]
    rng.shuffle(phases)
    cases, key = {}, {}
    for i, phase in enumerate(phases, start=1):
        case, delay = f"C{i:02d}", rng.randint(140, 340)
        row = capture(phase, delay)
        if row["status"] != "complete" or any(row.get(k) is None for k in BASE | CLIENT):
            raise ValueError(f"{case}: incomplete observation, review packet was not produced")
        cases[case] = row
        key[case] = {"phase": phase, "injected_ms": delay, "request_id": row["request_id"]}
    (private / "key.json").write_text(json.dumps({"seed": seed, "cases": key}, indent=2) + "\n")
    packet(directory / "baseline.csv", cases, BASE)
    packet(directory / "instrumented.csv", cases, BASE | CLIENT)
    with (directory / "answers.csv").open("w", newline="") as handle:
        writer = csv.writer(handle)
        writer.writerow(["Case", "Diagnosis"])
        writer.writerows((case, "") for case in cases)


def score(key_path, responses):
    key = json.loads(key_path.read_text())["cases"]
    with responses.open(newline="") as handle:
        rows = list(csv.DictReader(handle))
    answers = {row["Case"].strip(): row["Diagnosis"].strip().lower() for row in rows}
    if len(rows) != len(key) or answers.keys() != key.keys() or set(answers.values()) - set(ANSWERS):
        raise ValueError("provide each case once with a diagnosis of setup, queue, consumption, or unknown")
    correct = sum(answers[case] == expected["phase"] for case, expected in key.items())
    print(f"{correct}/{len(key)} correct")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    generate_cmd = commands.add_parser("generate")
    generate_cmd.add_argument("directory", type=Path)
    generate_cmd.add_argument("--seed", type=int, default=None)
    score_cmd = commands.add_parser("score")
    score_cmd.add_argument("key", type=Path)
    score_cmd.add_argument("responses", type=Path)
    args = parser.parse_args()
    if args.command == "generate":
        generate(args.directory, args.seed if args.seed is not None else secrets.randbits(64))
    else:
        score(args.key, args.responses)
