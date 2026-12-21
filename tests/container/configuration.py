"""Verify that real startup failures identify the setting without logging the document."""

import subprocess

from stack import CORE, ENGINE, Stack, write

MARKER = "rejected_input_marker"


def rejected(stack, text, rule, name="server.yaml"):
    write(stack.root / "core" / "server.yaml", text)
    result = subprocess.run(
        [
            ENGINE, "run", "--rm", "--network=none", "--read-only",
            "-v", stack.mount("core"), CORE, "--config", f"/fixture/{name}",
        ],
        check=False,
        timeout=20,
        capture_output=True,
        text=True,
    )
    diagnostic = result.stdout + result.stderr
    assert result.returncode == 1, f"expected startup rejection for {rule}"
    assert "suyori-core exited with error" in diagnostic, f"no startup diagnostic for {rule}"
    assert MARKER not in diagnostic, f"startup logged the marker for {rule}"
    assert rule in diagnostic, f"missing location or rule for {rule}"


def main():
    with Stack() as stack:
        config = stack.config(stack.a, stack.ops_a)
        rejected(stack, config.replace("file:///fixture/session", MARKER), "session_signing_key_file")
        rejected(stack, config + f"\n{MARKER}: [unfinished", "line")
        rejected(stack, config + f"\n{MARKER}: bad", "additionalProperties")
        rejected(
            stack,
            config.replace("cached:", f"{MARKER}:\n    preferred_groups: [{MARKER}, {MARKER}]"),
            "uniqueItems",
        )
        rejected(
            stack,
            config.replace("cached:", f"{MARKER}:\n    indexer_budgets: {{{MARKER}: {{timeout_ms: 500}}}}"),
            "indexer_budgets",
        )
        rejected(
            stack,
            config.replace("id: storage_local", f"id: {MARKER}").replace("id: metadata_anilist", f"id: {MARKER}"),
            "plugins[1].id",
        )
        rejected(stack, config, "failed to read", name=MARKER)
        rejected(stack, config + f"\npresentation:\n  catalog_files: [{MARKER}]", "catalog_files[0]")
        missing = config.replace("file:///fixture/dsn", f"file:///fixture/{MARKER}")
        rejected(stack, missing, "database.postgres.dsn_file")
        write(stack.root / "core" / MARKER, "  \n")
        rejected(stack, missing, "empty")
    print("Rejected ten invalid startup configurations without echoing input")


if __name__ == "__main__":
    main()
