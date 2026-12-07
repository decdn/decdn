"""Regression tests for the toolchain-pin checker.

The Rust version is written in three kinds of place (`rust-toolchain.toml`,
`Cargo.toml`'s `rust-version`, and the `toolchain:` input of every
`dtolnay/rust-toolchain` step), and each is read by a different tool, so none
can be derived from another. A bug here degrades to a quiet false pass: the check says the sites
agree while CI compiles on a different compiler from every developer.
"""

from __future__ import annotations

import importlib.util
import sys
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[3]
MODULE_PATH = REPO_ROOT / ".github/scripts/check_toolchain_pin.py"

_spec = importlib.util.spec_from_file_location("check_toolchain_pin", MODULE_PATH)
assert _spec and _spec.loader
ctp = importlib.util.module_from_spec(_spec)
sys.modules["check_toolchain_pin"] = ctp
_spec.loader.exec_module(ctp)


def build_repo(
    tmp_path: Path,
    *,
    channel: str = "1.95.0",
    rust_version: str = "1.95.0",
    refs: dict[str, list[str]] | None = None,
) -> Path:
    """A repo with the three kinds of site.

    `refs` maps a workflow filename to the action versions it references; the
    default is two workflows carrying two refs each, like ci.yml/release.yml.
    """
    if refs is None:
        refs = {"ci.yml": ["1.95.0", "1.95.0"], "release.yml": ["1.95.0"]}
    (tmp_path / "rust-toolchain.toml").write_text(
        f'[toolchain]\nchannel = "{channel}"\ncomponents = ["rustfmt", "clippy"]\n'
    )
    (tmp_path / "Cargo.toml").write_text(
        f'[workspace]\nmembers = []\n\n[workspace.package]\nrust-version = "{rust_version}"\n'
    )
    workflows = tmp_path / ".github" / "workflows"
    workflows.mkdir(parents=True)
    for name, versions in refs.items():
        body = "jobs:\n  build:\n    steps:\n"
        for v in versions:
            body += f"      - uses: dtolnay/rust-toolchain@{v}\n"
        (workflows / name).write_text(body)
    return tmp_path


def test_agreeing_sites_pass(tmp_path):
    assert ctp.check(build_repo(tmp_path)) == []


def test_drifted_toolchain_file_is_named(tmp_path):
    errors = ctp.check(build_repo(tmp_path, channel="1.96.0"))
    assert len(errors) == 1, errors
    assert "rust-toolchain.toml" in errors[0]
    assert "1.96.0" in errors[0]


def test_drifted_rust_version_is_named(tmp_path):
    errors = ctp.check(build_repo(tmp_path, rust_version="1.94.0"))
    assert len(errors) == 1, errors
    assert "Cargo.toml" in errors[0]


def test_one_drifted_action_ref_is_named_with_its_line(tmp_path):
    repo = build_repo(tmp_path, refs={"ci.yml": ["1.95.0", "1.96.0", "1.95.0"]})
    errors = ctp.check(repo)
    assert len(errors) == 1, errors
    assert "ci.yml:5" in errors[0], errors[0]
    assert "1.96.0" in errors[0]


def test_two_part_rust_version_is_refused_even_when_it_would_match(tmp_path):
    """`1.95` satisfies cargo but is not the string the other sites carry."""
    errors = ctp.check(build_repo(tmp_path, rust_version="1.95"))
    assert len(errors) == 1, errors
    assert "Cargo.toml" in errors[0]
    assert "X.Y.Z" in errors[0]


def test_floating_channel_is_refused(tmp_path):
    errors = ctp.check(build_repo(tmp_path, channel="stable"))
    assert any("rust-toolchain.toml" in e and "stable" in e for e in errors), errors


def test_zero_action_refs_is_a_failure_not_a_pass(tmp_path):
    """A regex that matches nothing must not report agreement."""
    errors = ctp.check(build_repo(tmp_path, refs={"ci.yml": []}))
    assert len(errors) == 1, errors
    assert "no dtolnay/rust-toolchain" in errors[0]


def test_a_comment_naming_the_action_is_not_a_site(tmp_path):
    repo = build_repo(tmp_path)
    ci = repo / ".github/workflows/ci.yml"
    ci.write_text("# bump every dtolnay/rust-toolchain@… ref together\n" + ci.read_text())
    assert ctp.check(repo) == []


def test_a_yaml_extension_workflow_is_a_site_too(tmp_path):
    """GitHub Actions accepts both spellings; a `.yaml` workflow must not escape."""
    repo = build_repo(tmp_path, refs={"ci.yml": ["1.95.0"]})
    (repo / ".github/workflows/extra.yaml").write_text(
        "jobs:\n  build:\n    steps:\n      - uses: dtolnay/rust-toolchain@1.96.0\n"
    )
    errors = ctp.check(repo)
    assert len(errors) == 1, errors
    assert "extra.yaml:4" in errors[0]


def test_missing_workspace_rust_version_is_a_failure(tmp_path):
    repo = build_repo(tmp_path)
    (repo / "Cargo.toml").write_text("[workspace]\nmembers = []\n")
    errors = ctp.check(repo)
    assert len(errors) == 1, errors
    assert "rust-version" in errors[0]


def test_the_real_repository_agrees():
    assert ctp.check(REPO_ROOT) == []


def test_with_toolchain_override_is_the_site_value(tmp_path):
    """`with: toolchain:` wins over the `@ref`, so it is what CI compiles on."""
    repo = build_repo(tmp_path, refs={"ci.yml": ["1.95.0"]})
    ci = repo / ".github/workflows/ci.yml"
    ci.write_text(ci.read_text() + "        with:\n          toolchain: 1.96.0\n")
    errors = ctp.check(repo)
    assert len(errors) == 1, errors
    assert "ci.yml:4" in errors[0] and "1.96.0" in errors[0], errors[0]


def test_with_toolchain_expression_is_unverifiable_not_a_pass(tmp_path):
    repo = build_repo(tmp_path, refs={"ci.yml": ["1.95.0"]})
    ci = repo / ".github/workflows/ci.yml"
    ci.write_text(ci.read_text() + "        with:\n          toolchain: ${{ matrix.rust }}\n")
    errors = ctp.check(repo)
    assert len(errors) == 1, errors
    assert "${{" in errors[0]


def test_with_block_of_the_next_step_does_not_leak(tmp_path):
    """A `toolchain:` under a later step's `with:` is not this step's override."""
    repo = build_repo(tmp_path, refs={"ci.yml": ["1.95.0"]})
    ci = repo / ".github/workflows/ci.yml"
    ci.write_text(
        ci.read_text()
        + "        with:\n          components: clippy\n"
        + "      - uses: some/other-action@v1\n        with:\n          toolchain: 1.96.0\n"
    )
    assert ctp.check(repo) == []


def test_quoted_uses_value_is_a_site(tmp_path):
    repo = build_repo(tmp_path, refs={"ci.yml": ["1.95.0"]})
    ci = repo / ".github/workflows/ci.yml"
    ci.write_text(ci.read_text() + '      - uses: "dtolnay/rust-toolchain@1.96.0"\n')
    errors = ctp.check(repo)
    assert len(errors) == 1, errors
    assert "ci.yml:5" in errors[0] and "1.96.0" in errors[0]


def test_commented_out_step_is_not_a_site(tmp_path):
    repo = build_repo(tmp_path, refs={"ci.yml": ["1.95.0"]})
    ci = repo / ".github/workflows/ci.yml"
    ci.write_text(ci.read_text() + "      # - uses: dtolnay/rust-toolchain@1.90.0\n")
    assert ctp.check(repo) == []


def test_only_a_commented_out_step_is_zero_sites(tmp_path):
    repo = build_repo(tmp_path, refs={"ci.yml": []})
    ci = repo / ".github/workflows/ci.yml"
    ci.write_text(ci.read_text() + "      # - uses: dtolnay/rust-toolchain@1.95.0\n")
    errors = ctp.check(repo)
    assert len(errors) == 1, errors
    assert "no dtolnay/rust-toolchain" in errors[0]


def test_composite_action_is_a_site(tmp_path):
    repo = build_repo(tmp_path, refs={"ci.yml": ["1.95.0"]})
    action = repo / ".github/actions/rust-setup/action.yml"
    action.parent.mkdir(parents=True)
    action.write_text("runs:\n  steps:\n    - uses: dtolnay/rust-toolchain@1.96.0\n")
    errors = ctp.check(repo)
    assert len(errors) == 1, errors
    assert "actions/rust-setup/action.yml:3" in errors[0]


def test_majority_tie_reports_every_site(tmp_path):
    repo = build_repo(
        tmp_path,
        channel="1.96.0",
        rust_version="1.95.0",
        refs={"ci.yml": ["1.96.0", "1.95.0"]},
    )
    errors = ctp.check(repo)
    assert len(errors) == 1, errors
    for site in ("rust-toolchain.toml", "Cargo.toml", "ci.yml:4", "ci.yml:5"):
        assert site in errors[0], (site, errors[0])


def test_missing_channel_is_a_failure(tmp_path):
    repo = build_repo(tmp_path)
    (repo / "rust-toolchain.toml").write_text('[toolchain]\ncomponents = ["rustfmt"]\n')
    errors = ctp.check(repo)
    assert len(errors) == 1, errors
    assert "channel" in errors[0]


# `--set` is the only tool that writes the pin. Most tests write with it and
# then ask the reader, so a site the writer misses shows up as drift.


def test_set_round_trips_through_the_check(tmp_path):
    repo = build_repo(tmp_path)
    assert ctp.set_pin(repo, "1.96.0") == ([], [])
    assert ctp.check(repo) == []
    sites, _ = ctp.collect_sites(repo)
    assert {v for _, v in sites} == {"1.96.0"}, sites


def test_set_rewrites_the_with_toolchain_input_not_the_ref(tmp_path):
    repo = build_repo(tmp_path, refs={"ci.yml": []})
    ci = repo / ".github/workflows/ci.yml"
    sha = "683b588c487a69d01f6c6ddf40f036ff682cc2c8"
    ci.write_text(
        ci.read_text()
        + f"      - uses: dtolnay/rust-toolchain@{sha} # master\n"
        + "        with:\n          toolchain: 1.95.0\n          components: clippy\n"
    )
    assert ctp.set_pin(repo, "1.96.0") == ([], [])
    text = ci.read_text()
    assert f"dtolnay/rust-toolchain@{sha} # master\n" in text
    assert "          toolchain: 1.96.0\n" in text
    assert ctp.check(repo) == []


def test_set_rewrites_a_quoted_with_toolchain_input(tmp_path):
    repo = build_repo(tmp_path, refs={"ci.yml": []})
    ci = repo / ".github/workflows/ci.yml"
    ci.write_text(
        ci.read_text()
        + "      - uses: dtolnay/rust-toolchain@master\n"
        + '        with:\n          toolchain: "1.95.0"\n'
    )
    assert ctp.set_pin(repo, "1.96.0") == ([], [])
    assert '          toolchain: "1.96.0"\n' in ci.read_text()
    assert ctp.check(repo) == []


def test_set_rewrites_a_bare_version_ref(tmp_path):
    repo = build_repo(tmp_path, refs={"ci.yml": ["1.95.0"]})
    action = repo / ".github/actions/rust-setup/action.yml"
    action.parent.mkdir(parents=True)
    action.write_text('runs:\n  steps:\n    - uses: "dtolnay/rust-toolchain@1.95.0"\n')
    assert ctp.set_pin(repo, "1.96.0") == ([], [])
    assert "      - uses: dtolnay/rust-toolchain@1.96.0\n" in (
        repo / ".github/workflows/ci.yml"
    ).read_text()
    assert '"dtolnay/rust-toolchain@1.96.0"' in action.read_text()
    assert ctp.check(repo) == []


def test_set_refuses_a_version_that_is_not_x_y_z(tmp_path):
    repo = build_repo(tmp_path)
    before = {p: p.read_text() for p in repo.rglob("*") if p.is_file()}
    for bad in ("1.96", "stable", "1.96.0-beta.1", "v1.96.0", "1.96.0\n"):
        errors, warnings = ctp.set_pin(repo, bad)
        assert warnings == []
        assert len(errors) == 1 and "X.Y.Z" in errors[0], (bad, errors)
    assert {p: p.read_text() for p in repo.rglob("*") if p.is_file()} == before


def test_set_leaves_unrelated_lines_alone(tmp_path):
    repo = build_repo(tmp_path, refs={"ci.yml": []})
    (repo / "Cargo.toml").write_text(
        "[workspace]\nmembers = []\n\n"
        '[workspace.package]\nversion = "1.95.0"\nrust-version = "1.95.0"\n\n'
        '[workspace.dependencies]\nrust-version = "1.95.0"\n'
    )
    ci = repo / ".github/workflows/ci.yml"
    ci.write_text(
        ci.read_text()
        + "      - uses: dtolnay/rust-toolchain@1.95.0\n"
        + "      # - uses: dtolnay/rust-toolchain@1.95.0\n"
        + "      - uses: some/other-action@v1\n"
        + "        with:\n          toolchain: 1.95.0\n"
        + "      - run: echo 1.95.0\n"
    )
    assert ctp.set_pin(repo, "1.96.0") == ([], [])
    assert (repo / "Cargo.toml").read_text() == (
        "[workspace]\nmembers = []\n\n"
        '[workspace.package]\nversion = "1.95.0"\nrust-version = "1.96.0"\n\n'
        '[workspace.dependencies]\nrust-version = "1.95.0"\n'
    )
    text = ci.read_text()
    assert "      - uses: dtolnay/rust-toolchain@1.96.0\n" in text
    assert "      # - uses: dtolnay/rust-toolchain@1.95.0\n" in text
    assert "          toolchain: 1.95.0\n" in text
    assert "      - run: echo 1.95.0\n" in text
    assert ctp.check(repo) == []


def test_set_leaves_an_expression_for_the_check_to_name(tmp_path):
    repo = build_repo(tmp_path, refs={"ci.yml": ["1.95.0"]})
    ci = repo / ".github/workflows/ci.yml"
    ci.write_text(ci.read_text() + "        with:\n          toolchain: ${{ matrix.rust }}\n")
    assert ctp.set_pin(repo, "1.96.0") == ([], [])
    assert "toolchain: ${{ matrix.rust }}" in ci.read_text()
    errors = ctp.check(repo)
    assert len(errors) == 1 and "${{" in errors[0], errors


def test_set_updates_exact_old_pin_mentions_in_every_prose_file(tmp_path):
    repo = build_repo(tmp_path)
    (repo / "CONTRIBUTING.md").write_text(
        "pins Rust `1.95.0` with rustfmt\n"
        "rustc --version            # 1.95.0\n"
        "(currently `1.95.0`); other setups install `1.95.0`.\n"
        "MSRV (→ 1.95.0) is the floor.\n"
        "unrelated: 1.95.01, 21.95.0, 1.95.0.1, v1.95\n"
    )
    (repo / "CLAUDE.md").write_text("**Language:** Rust (edition 2024, MSRV 1.95.0).\n")
    assert ctp.set_pin(repo, "1.96.0") == ([], [])
    assert (repo / "CLAUDE.md").read_text() == "**Language:** Rust (edition 2024, MSRV 1.96.0).\n"
    assert (repo / "CONTRIBUTING.md").read_text() == (
        "pins Rust `1.96.0` with rustfmt\n"
        "rustc --version            # 1.96.0\n"
        "(currently `1.96.0`); other setups install `1.96.0`.\n"
        "MSRV (→ 1.96.0) is the floor.\n"
        "unrelated: 1.95.01, 21.95.0, 1.95.0.1, v1.95\n"
    )


def test_set_main_writes_then_exits_through_the_check(tmp_path, monkeypatch, capsys):
    repo = build_repo(tmp_path)
    monkeypatch.setattr(
        ctp.subprocess,
        "run",
        lambda *a, **k: ctp.subprocess.CompletedProcess(a, 0, stdout=f"{repo}\n"),
    )
    assert ctp.main(["--set", "1.96.0"]) == 0
    assert "toolchain pin OK (1.96.0 at 5 sites)" in capsys.readouterr().out
    assert ctp.main(["--set", "nope"]) == 1
    assert "X.Y.Z" in capsys.readouterr().err


def test_set_leaves_a_sha_or_branch_ref_with_no_input_alone(tmp_path):
    """A ref that is not X.Y.Z names the action's code; rewriting it would unpin it."""
    repo = build_repo(tmp_path, refs={"ci.yml": ["1.95.0"]})
    ci = repo / ".github/workflows/ci.yml"
    sha = "683b588c487a69d01f6c6ddf40f036ff682cc2c8"
    sha_line = f"      - uses: dtolnay/rust-toolchain@{sha} # master\n"
    master_line = "      - uses: dtolnay/rust-toolchain@master\n"
    ci.write_text(ci.read_text() + sha_line + master_line)
    assert ctp.set_pin(repo, "1.96.0") == ([], [])
    text = ci.read_text()
    assert sha_line in text and master_line in text
    errors = ctp.check(repo)
    assert any("ci.yml:5" in e and sha in e for e in errors), errors
    assert any("ci.yml:6" in e and "master" in e for e in errors), errors


def test_set_leaves_a_floating_toolchain_input_for_the_check_to_name(tmp_path):
    repo = build_repo(tmp_path, refs={"ci.yml": ["1.95.0"]})
    ci = repo / ".github/workflows/ci.yml"
    ci.write_text(ci.read_text() + "        with:\n          toolchain: stable\n")
    assert ctp.set_pin(repo, "1.96.0") == ([], [])
    assert "          toolchain: stable\n" in ci.read_text()
    errors = ctp.check(repo)
    assert any("ci.yml:4" in e and "stable" in e for e in errors), errors


def test_set_with_a_floating_old_channel_leaves_prose_alone_and_warns(tmp_path):
    repo = build_repo(tmp_path, channel="stable")
    prose = "use the stable toolchain; CI pins 1.95.0\n"
    (repo / "CONTRIBUTING.md").write_text(prose)
    errors, warnings = ctp.set_pin(repo, "1.96.0")
    assert errors == []
    assert len(warnings) == 1 and "'stable'" in warnings[0], warnings
    assert (repo / "CONTRIBUTING.md").read_text() == prose
    assert ctp.check(repo) == []


def test_main_with_no_arguments_only_checks(tmp_path, monkeypatch, capsys):
    """CI and the pre-commit hook run with no arguments: a drifted repo stays drifted."""
    repo = build_repo(tmp_path, rust_version="1.94.0")
    before = {p: p.read_bytes() for p in repo.rglob("*") if p.is_file()}
    monkeypatch.setattr(
        ctp.subprocess,
        "run",
        lambda *a, **k: ctp.subprocess.CompletedProcess(a, 0, stdout=f"{repo}\n"),
    )
    assert ctp.main([]) == 1
    assert "Cargo.toml" in capsys.readouterr().err
    assert {p: p.read_bytes() for p in repo.rglob("*") if p.is_file()} == before
