"""Check the runtime's resolved normal/build graph, excluding dev features."""

from pathlib import Path
import subprocess
import sys
import tomllib

ROOT = Path(__file__).resolve().parents[1]
TRANSPORT = {
    "aws-smithy-http-client", "hyper", "hyper-rustls", "hyper-util",
    "native-tls", "reqwest", "rustls", "tokio-rustls",
}
TEST_ONLY = {"dynoxide-rs", "tabulary-test"}


def check(feature_args):
    workspace = tomllib.loads((ROOT / "Cargo.toml").read_text())
    sdk = workspace["workspace"]["dependencies"]["aws-sdk-dynamodb"]
    if sdk != {"version": "1.130.0", "default-features": False}:
        raise SystemExit("keep SDK API floor 1.130.0 and defaults disabled")

    result = subprocess.run(
        [
            "cargo", "tree", "--locked", "-p", "tabulary-runtime",
            "--edges", "normal,build", "--prefix", "none",
            "--format", "{p}|{f}", "--no-dedupe", *feature_args,
        ],
        cwd=ROOT,
        check=True,
        capture_output=True,
        text=True,
    )
    packages = [line.split("|", 1) for line in result.stdout.splitlines()]
    sdk_rows = {(package, features) for package, features in packages
                if package.split()[0] == "aws-sdk-dynamodb"}
    if len(sdk_rows) != 1 or any(features for _, features in sdk_rows):
        raise SystemExit(f"expected one SDK version with no features, found {sdk_rows}")

    names = {package.split()[0] for package, _ in packages}
    forbidden = sorted(names & (TRANSPORT | TEST_ONLY | {"aws-sdk-secretsmanager"}))
    if forbidden:
        raise SystemExit(f"unexpected runtime dependencies: {forbidden}")
    if ("crucible-server-runtime-rust" in names) != ("--all-features" in feature_args):
        raise SystemExit("Crucible must enter the graph only when enabled")

    print(f"{next(iter(sdk_rows))[0]} has no transport ({' '.join(feature_args) or 'default'})")


if __name__ == "__main__":
    check(sys.argv[1:])
