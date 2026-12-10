"""Synchronize table/model definitions; generator output is the only allowed difference."""
import argparse
from pathlib import Path
import re


def definitions(text):
    return re.sub(r"generator client \{.*?\}", "", text, flags=re.S).strip()


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--agent", type=Path, required=True, help="Music_Agent checkout root")
    p.add_argument("--check", action="store_true")
    args = p.parse_args()
    canonical = (Path(__file__).resolve().parents[1] / "schema.prisma").read_text()
    target = args.agent / "multi-agents-system/prisma/schema.prisma"
    if args.check:
        if definitions(canonical) != definitions(target.read_text()):
            raise SystemExit("Schema drift detected")
        print("Schema definitions match.")
    else:
        target.write_text(canonical.replace('provider = "prisma-client-py"', 'provider = "prisma-client-py"\n  output   = "../src/prisma_client"'), encoding="utf-8")


if __name__ == "__main__":
    main()
