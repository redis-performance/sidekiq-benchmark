"""Run queue workloads against two isolated, verified single-group Redis endpoints."""
import argparse
import json
import re
import socket
import subprocess
import tempfile
import uuid
from pathlib import Path
from urllib.parse import urlsplit

GROUPS = ("X25519", "X25519MLKEM768")


def run(binary, endpoint, ca, group, out):
    args = [str(binary), "--url", endpoint, "--tls-ca", str(ca), "--workers", "1",
            "--jobs", "25", "--queue", f"pq-{uuid.uuid4().hex}", "--timeout", "20",
            "--output", str(out), "--quiet", "--tls-percentiles", "0,50,99.9,100"]
    if group:
        args += ["--tls-groups", group]
    if "resque" in binary.name:
        args += ["--idle-poll-duration-s", "1"]
    return subprocess.run(args, text=True, capture_output=True, timeout=60)


def check(binary, endpoints, ca):
    with tempfile.TemporaryDirectory() as tmp:
        for index, (group, endpoint) in enumerate(zip(GROUPS, endpoints)):
            out = Path(tmp) / f"{index}.json"
            result = run(binary, endpoint, ca, group, out)
            assert result.returncode == 0, (result.stderr, result.stdout)
            report = json.loads(out.read_text())
            assert report["results"][0]["total_jobs"] == 25, report["results"]
            tls = report["tls"]
            assert tls["requested_group"] == group
            assert tls["first_negotiated"] == {"protocol": "TLSv1_3",
                    "group": group, "cipher_suite": "TLS13_AES_128_GCM_SHA256"}, tls
            h = tls["handshakes"]
            assert h["observations"] == h["full"] + h["resumed"] >= 2, h
            assert h["failed"] == h["unfinished"] == 0 and h["max_us"] > 0, h
            assert h["percentiles_us"]["p99.9"] is None
            assert h["percentiles_us"]["p100"] is not None
            assert sum(sec["observations"] for sec in tls["seconds"]) == h["observations"]
            assert "TLS handshake latency (us)" in result.stdout
            failed = run(binary, endpoint, ca, GROUPS[1 - index], out)
            assert failed.returncode != 0 and re.search(r"[1-9]\d* failed", failed.stderr), failed.stderr
        ordinary = run(binary, endpoints[0], ca, None, out)
        assert ordinary.returncode == 0, ordinary.stderr
        assert json.loads(out.read_text())["tls"]["requested_group"] is None

        # TCP failure never starts TLS. A Redis AUTH error happens after TLS.
        with socket.socket() as reserved:
            reserved.bind(("127.0.0.1", 0))
            refused = run(binary, f"rediss://127.0.0.1:{reserved.getsockname()[1]}", ca, GROUPS[0], out)
            assert refused.returncode != 0 and "0 full, 0 resumed, 0 failed" in refused.stderr, refused.stderr
        parsed = urlsplit(endpoints[0])
        unauth = parsed._replace(netloc=":incorrect@" + parsed.netloc.split("@")[-1]).geturl()
        denied = run(binary, unauth, ca, GROUPS[0], out)
        assert denied.returncode != 0 and re.search(r"[1-9]\d* full, 0 resumed, 0 failed", denied.stderr), denied.stderr


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary", type=Path)
    parser.add_argument("ca", type=Path)
    parser.add_argument("classical_url")
    parser.add_argument("hybrid_url")
    args = parser.parse_args()
    check(args.binary.resolve(), (args.classical_url, args.hybrid_url), args.ca)
