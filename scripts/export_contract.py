import argparse
import json
from pathlib import Path
from backend import app


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--flutter", type=Path)
    args = p.parse_args()
    root = Path(__file__).resolve().parents[1]
    (root / "docs/openapi.json").write_text(json.dumps(app.openapi(), indent=2, ensure_ascii=False)+"\n", encoding="utf-8")
    if args.flutter:
        target = root / "docs/fixtures/song.json"
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes((args.flutter / "docs/fixtures/song.json").read_bytes())


if __name__ == "__main__":
    main()
