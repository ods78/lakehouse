"""Guarded cleanup for a Stage 5.5 run.

Only names of the form s55_<rid>_* are ever dropped.  Evidence databases are
kept by default; pass --yes to actually remove them.
"""
import argparse
import json

from config import DATASET_SIZES, REST, utc_now
from engines import cleanup


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--rid", required=True)
    ap.add_argument("--yes", action="store_true", help="perform the deletion")
    args = ap.parse_args()
    if not args.rid.startswith("s55") or not args.rid.replace("_", "").isalnum():
        raise SystemExit("refusing: rid must start with s55 and be alphanumeric/underscore")
    print(json.dumps({"rid": args.rid, "rest": REST, "dry_run": not args.yes,
                      "generated_at": utc_now()}, indent=2))
    if not args.yes:
        print("dry run only; pass --yes to drop s55_%s_* namespaces and databases" % args.rid)
        return
    result = cleanup(args.rid, DATASET_SIZES)
    print(json.dumps(result, indent=2))


if __name__ == "__main__":
    main()
