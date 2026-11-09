#!/usr/bin/env python3
"""Read-only supplemental block checks; SQL and verified TLS execute in containers."""
import datetime
import json
from pathlib import Path
import subprocess


COMPOSE = ["docker", "compose", "-f", "compose.yaml", "-f", "compose.restore.yaml"]


def sql(service, query):
    raw = subprocess.run(
        COMPOSE + ["exec", "-T", service, "psql", "-U", "postgres", "-d", "social", "-Atc", query],
        check=True, capture_output=True, text=True,
    ).stdout
    return [json.loads(line) for line in raw.splitlines() if line]


def main():
    manifest = json.loads(Path("docs/evidence/restored-sample-manifest.json").read_text())
    selected = {row["viewer_id"] for row in manifest["viewers"]}
    posts, pairs = {}, []
    for shard in range(4):
        for row in sql(f"shard{shard}", "SELECT json_build_object('author',author_id,'post',post_id) FROM (SELECT DISTINCT ON(author_id) author_id,post_id FROM posts WHERE state='LIVE' ORDER BY author_id,post_id DESC) p"):
            posts[row["author"]] = row["post"]
        for row in sql(f"shard{shard}", "SELECT json_build_object('lo',lo_id,'hi',hi_id,'lo_blocks_hi',lo_blocks_hi,'hi_blocks_lo',hi_blocks_lo) FROM blocks WHERE lo_blocks_hi OR hi_blocks_lo ORDER BY lo_id,hi_id"):
            row["pair_owner"] = shard
            pairs.append(row)
    candidates = [p for p in pairs if p["lo"] in posts and p["hi"] in posts and (p["lo"] in selected or p["hi"] in selected)]
    candidates.sort(key=lambda p: (p["pair_owner"], p["lo"], p["hi"]))
    chosen = {}
    for pair in candidates:
        chosen.setdefault(pair["pair_owner"], pair)
    if not chosen:
        raise RuntimeError("No sampled block participant with live posts on both sides; coverage is unavailable")
    # Credentials stay in memory and curl's stdin; never print or persist them.
    auth = json.loads(subprocess.run(COMPOSE + ["exec", "-T", "api", "cat", "/secrets/auth-tokens.json"], check=True, capture_output=True, text=True).stdout)
    credentials = {viewer: token for token, viewer in auth.items()}
    checks = []
    for pair in chosen.values():
        for viewer, other in [(pair["lo"], pair["hi"]), (pair["hi"], pair["lo"])]:
            for path, expected in [
                (f"/users/{viewer}", 200),
                (f"/posts/{viewer}/{posts[viewer]}", 200),
                (f"/users/{other}", 404),
                (f"/posts/{other}/{posts[other]}", 404),
            ]:
                config = "\n".join([
                    "silent", "show-error", "max-time = 15",
                    'cacert = "/secrets/ca.crt"',
                    "url = " + json.dumps("https://api:8443" + path),
                    "header = " + json.dumps("Authorization: Bearer " + credentials[viewer]),
                    'write-out = "\\n%{http_code}"',
                ]) + "\n"
                result = subprocess.run(COMPOSE + ["exec", "-T", "api", "curl", "--config", "-"], input=config, capture_output=True, text=True, check=True)
                body, status = result.stdout.rsplit("\n", 1)
                status = int(status)
                checks.append({"viewer": viewer, "viewer_in_tls_sample": viewer in selected, "path": path, "status": status, "expected": expected, "pass": status == expected})
                if status != expected:
                    raise RuntimeError(f"visibility assertion failed: {path}, actual {status}, expected {expected}")
    evidence = {"pass": True, "at": datetime.datetime.now(datetime.timezone.utc).isoformat(), "scope": "Read-only verified TLS checks of pre-existing blocked pairs with at least one sampled viewer; both directions, live profiles/posts; own-object 200 controls. Every HTTP request ran inside the API container. No fixture changes.", "selection": "First lexicographic eligible pair per PAIR owner, requiring live posts on both sides and at least one selected viewer", "pairs": list(chosen.values()), "checks": checks, "pair_owners_without_eligible_sample_pair": [s for s in range(4) if s not in chosen]}
    Path("docs/evidence/sampled-block-visibility.json").write_text(json.dumps(evidence, indent=2) + "\n")
    print(f"PASS: {len(checks)} verified TLS assertions across {len(chosen)} existing blocked pairs; both directions checked")


if __name__ == "__main__":
    main()
