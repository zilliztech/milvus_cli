from __future__ import annotations

import importlib
from click.testing import CliRunner
import pytest

import milvus_cli.scripts.helper_client_cli as helper_client_cli
import milvus_cli.scripts.milvus_client_cli as milvus_client_cli
import milvus_cli.scripts.milvus_cli as milvus_cli_entry
from milvus_cli.Types import ConnectException
from milvus_cli.utils import Completer, WELCOME_MSG


ALL_GROUPS = [
    "show",
    "set",
    "list",
    "rename",
    "create",
    "grant",
    "revoke",
    "load",
    "release",
    "delete",
    "use",
    "insert",
    "upsert",
    "alter",
    "update",
    "transfer",
]


def test_root_help_is_categorized_and_has_tips():
    runner = CliRunner()
    result = runner.invoke(milvus_client_cli.cli, ["help"], prog_name="milvus_cli", terminal_width=100)
    assert result.exit_code == 0
    out = result.output
    assert "Usage: milvus_cli [OPTIONS] [COMMAND] [ARGS]..." in out
    for section in (
        "Connection & Session:",
        "Browse & Inspect:",
        "Schema & Lifecycle:",
        "Data & Files:",
        "Access & Cluster:",
        "Tips:",
    ):
        assert section in out
    assert "help --all" in out
    assert not out.rstrip().endswith("None")


def test_help_all_lists_commands_and_subcommands():
    runner = CliRunner()
    for flag in ("--all", "-a"):
        result = runner.invoke(milvus_client_cli.cli, ["help", flag], prog_name="milvus_cli")
        assert result.exit_code == 0
        out = result.output
        assert "All Milvus CLI commands" in out
        assert "Connection & Session:" in out
        assert "create" in out
        assert "collection" in out
        assert "output" in out
        assert "List all roles in Milvus Example:" not in out
        assert "List all users in Milvus Example:" not in out


def test_help_for_group_and_nested_subcommands_preserves_formatting():
    runner = CliRunner()

    res_create = runner.invoke(milvus_client_cli.cli, ["help", "create"], prog_name="milvus_cli")
    assert res_create.exit_code == 0
    assert "Usage: milvus_cli create [OPTIONS] COMMAND [ARGS]..." in res_create.output
    assert "collection" in res_create.output

    res_cc = runner.invoke(
        milvus_client_cli.cli, ["help", "create", "collection"], prog_name="milvus_cli"
    )
    assert res_cc.exit_code == 0
    assert "Usage: milvus_cli create collection [OPTIONS]" in res_cc.output
    # Ensure structured JSON block is NOT collapsed onto a single line
    lines = [line.strip() for line in res_cc.output.splitlines()]
    assert '"collection_name": "my_collection",' in lines
    assert '"fields": [' in lines

    res_show_col = runner.invoke(
        milvus_client_cli.cli, ["help", "show", "collection"], prog_name="milvus_cli"
    )
    assert res_show_col.exit_code == 0
    assert "Usage: milvus_cli show collection [OPTIONS]" in res_show_col.output

    res_set_out = runner.invoke(
        milvus_client_cli.cli, ["help", "set", "output"], prog_name="milvus_cli"
    )
    assert res_set_out.exit_code == 0
    assert "Usage: milvus_cli set output [OPTIONS]" in res_set_out.output

    res_conn = runner.invoke(milvus_client_cli.cli, ["help", "connect"], prog_name="milvus_cli")
    assert res_conn.exit_code == 0
    assert "Usage: milvus_cli connect [OPTIONS]" in res_conn.output


def test_show_docstring_no_longer_claims_nonexistent_show_connection():
    runner = CliRunner()
    res = runner.invoke(milvus_client_cli.cli, ["help", "show"], prog_name="milvus_cli")
    assert res.exit_code == 0
    assert "Show connection," not in res.output


def test_help_unknown_command_and_subcommand_suggest_matches():
    runner = CliRunner()

    r1 = runner.invoke(milvus_client_cli.cli, ["help", "creat"], prog_name="milvus_cli")
    assert r1.exit_code != 0
    assert "Unknown command 'creat'" in r1.output
    assert "Did you mean: create" in r1.output

    r2 = runner.invoke(
        milvus_client_cli.cli, ["help", "create", "colection"], prog_name="milvus_cli"
    )
    assert r2.exit_code != 0
    assert "Unknown subcommand 'colection' for 'create'" in r2.output
    assert "Did you mean: collection" in r2.output

    r3 = runner.invoke(
        milvus_client_cli.cli, ["help", "connect", "extra"], prog_name="milvus_cli"
    )
    assert r3.exit_code != 0
    assert "has no subcommands" in r3.output


def test_short_dash_h_option_works_across_root_group_and_leaf():
    runner = CliRunner()
    for args in (["-h"], ["create", "-h"], ["connect", "-h"], ["create", "collection", "-h"]):
        res = runner.invoke(milvus_client_cli.cli, args, prog_name="milvus_cli")
        assert res.exit_code == 0, f"Failed for {args}: {res.output}"
        assert "Usage: milvus_cli" in res.output


def test_all_parent_groups_show_subcommands_when_invoked_without_args():
    runner = CliRunner()
    for grp in ALL_GROUPS:
        res = runner.invoke(milvus_client_cli.cli, [grp], prog_name="milvus_cli")
        assert "Error: Missing command." not in res.output
        assert "Commands:" in res.output, f"Group {grp} did not print Commands: {res.output}"


def test_click_resolve_command_suggests_close_matches():
    runner = CliRunner()
    r1 = runner.invoke(milvus_client_cli.cli, ["lst"], prog_name="milvus_cli")
    assert r1.exit_code == 2
    assert "Did you mean: list" in r1.output

    r2 = runner.invoke(milvus_client_cli.cli, ["create", "colection"], prog_name="milvus_cli")
    assert r2.exit_code == 2
    assert "Did you mean: collection" in r2.output


@pytest.mark.parametrize("exit_cmd", ["exit", "quit"])
def test_repl_exits_cleanly_with_exit_and_quit_even_after_helper_cli_import(
    monkeypatch, capsys, tmp_path, exit_cmd
):
    # Ensure importing milvus_cli (which imports helper_cli) does NOT shadow exit handler (#130, #131)
    importlib.reload(milvus_cli_entry)
    monkeypatch.setattr("pathlib.Path.home", lambda: tmp_path)

    prompts = iter(["version", exit_cmd, "version"])

    class FakeSession:
        def __init__(self, *args, **kwargs):
            pass

        def prompt(self, *args, **kwargs):
            return next(prompts)

    monkeypatch.setattr(helper_client_cli, "PromptSession", FakeSession)
    helper_client_cli.runCliPrompt(argv=[])

    captured = capsys.readouterr()
    assert "Milvus_CLI v" in captured.out
    assert "Thanks for using." in captured.out
    # Second 'version' after exit_cmd must not execute
    assert captured.out.count("Milvus_CLI v") == 1


def test_one_shot_cli_argv_dispatch(capsys):
    for flag in ("--version", "-V"):
        helper_client_cli.runCliPrompt(argv=[flag])
        out = capsys.readouterr().out
        assert "Milvus_CLI v" in out

    for flag in ("--help", "-h"):
        helper_client_cli.runCliPrompt(argv=[flag])
        out = capsys.readouterr().out
        assert "Usage: milvus_cli" in out
        assert "Tips:" in out

    helper_client_cli.runCliPrompt(argv=["help", "connect"])
    out = capsys.readouterr().out
    assert "Usage: milvus_cli connect [OPTIONS]" in out

    with pytest.raises(SystemExit) as exc_info:
        helper_client_cli.runCliPrompt(argv=["nonexistent_cmd"])
    assert exc_info.value.code != 0


def test_history_parses_prompt_toolkit_filehistory_and_clears(monkeypatch, tmp_path):
    hist_file = tmp_path / ".milvus_cli_history"
    hist_file.write_text(
        "\n"
        "# 2026-12-04 10:00:00.000000\n"
        "+connect -uri http://127.0.0.1:19530\n"
        "\n"
        "# 2026-12-04 10:01:00.000000\n"
        "+insert file -c test C:\\data\\vec.csv\n"
        "\n"
        "# 2026-12-04 10:02:00.000000\n"
        "+search\n"
        "+-c test\n",
        encoding="utf-8",
    )
    monkeypatch.setattr("pathlib.Path.home", lambda: tmp_path)

    runner = CliRunner()
    res = runner.invoke(milvus_client_cli.cli, ["history"], prog_name="milvus_cli")
    assert res.exit_code == 0
    assert "1  connect -uri http://127.0.0.1:19530" in res.output
    assert "2  insert file -c test C:\\data\\vec.csv" in res.output
    assert "3  search\n-c test" in res.output
    assert "#" not in res.output

    res_clear = runner.invoke(milvus_client_cli.cli, ["history", "clear"], prog_name="milvus_cli")
    assert res_clear.exit_code == 0
    assert "Command history cleared." in res_clear.output
    assert not hist_file.exists()


def test_repl_preserves_connect_exception_and_handles_bad_quotes(monkeypatch, capsys, tmp_path):
    monkeypatch.setattr("pathlib.Path.home", lambda: tmp_path)
    prompts = iter(['"unclosed', "trigger_conn_err", "quit"])

    class FakeSession:
        def __init__(self, *args, **kwargs):
            pass

        def prompt(self, *args, **kwargs):
            return next(prompts)

    def fake_cli(tokens, prog_name="milvus_cli"):
        if tokens == ["trigger_conn_err"]:
            raise ConnectException("TLS handshake failed: self-signed cert")
        if tokens == ["quit"]:
            helper_client_cli._quit_app = True

    monkeypatch.setattr(helper_client_cli, "PromptSession", FakeSession)
    monkeypatch.setattr(helper_client_cli, "cli", fake_cli)
    helper_client_cli.runCliPrompt(argv=[])

    captured = capsys.readouterr()
    assert "Invalid command syntax:" in captured.err
    assert "TLS handshake failed: self-signed cert" in captured.err


def test_completer_help_and_welcome_msg():
    comp = Completer(cli_instance=milvus_client_cli.cli)
    assert "quit" in comp.CMDS_DICT
    assert "--all " in comp.complete_help([""])
    assert "create" in comp.complete_help(["cre"])
    assert comp.complete_help(["create"]) == ["create "]
    assert "collection" in comp.complete_help(["create", "col"])
    assert comp.complete_help(["create", "collection"]) == ["collection "]
    assert "Type 'help' for commands" in WELCOME_MSG
