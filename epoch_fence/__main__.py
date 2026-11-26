"""Run a domain independently or apply an ordered, mixed raw fixture."""

import argparse
import json
from pathlib import Path

from .engine import Journal, Refused, encode, require
from .domain import DOMAINS


def open_engine(path):
    return Journal(path, DOMAINS)


def read_fixture(path):
    events = json.loads(Path(path).read_text(encoding="utf-8"))
    require(isinstance(events, list) and bool(events), "empty_or_invalid_fixture")
    return events


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--db", required=True, help="SQLite database path")
    commands = parser.add_subparsers(dest="command", required=True)
    for name in [*DOMAINS, "apply"]:
        commands.add_parser(name).add_argument("fixture", type=Path)
    for name in ("demo", "audit", "state"):
        commands.add_parser(name)
    args = parser.parse_args(argv)
    try:
        with open_engine(args.db) as engine:
            if args.command == "audit":
                result = engine.audit()
            elif args.command == "state":
                with engine.transaction():
                    result = engine.snapshot()
            else:
                path = (Path(__file__).resolve().parents[1] / "fixtures" / "demo.json"
                        if args.command == "demo" else args.fixture)
                events = read_fixture(path)
                if args.command in DOMAINS:
                    operations = DOMAINS[args.command].ACTIONS
                    require(all(isinstance(e, dict) and isinstance(e.get("op"), str)
                                and e["op"] in operations for e in events), "wrong_subsystem")
                result = [engine.apply(event) for event in events]
        print(json.dumps(result, indent=2, sort_keys=True, ensure_ascii=True, allow_nan=False))
    except (Refused, ValueError, OSError) as error:
        parser.exit(2, f"{error}\n")
    return int(args.command == "audit" and not result["verified"])


if __name__ == "__main__":
    raise SystemExit(main())
