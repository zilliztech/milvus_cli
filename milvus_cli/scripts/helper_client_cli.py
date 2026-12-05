import difflib
import sys
import click
import shlex
from pathlib import Path
from prompt_toolkit import PromptSession
from prompt_toolkit.history import FileHistory

from ..utils import WELCOME_MSG, EXIT_MSG, Completer, getPackageVersion
from ..prompt_style import MilvusLexer, MilvusCompleter, milvus_style
from ..Types import ConnectException, ParameterException
from .init_client_cli import cli


def print_help_msg(command, prog_name="milvus_cli", parent_ctx=None):
    """Print formatted help message for a Click command or group."""
    info_name = command.name if parent_ctx is not None else prog_name
    active_ctx = click.get_current_context(silent=True)
    ctx_kwargs = {"help_option_names": ["-h", "--help"], "max_content_width": 100}
    if active_ctx is not None and active_ctx.terminal_width:
        ctx_kwargs["terminal_width"] = active_ctx.terminal_width
    with click.Context(
        command,
        info_name=info_name,
        parent=parent_ctx,
        **ctx_kwargs,
    ) as ctx:
        click.echo(command.get_help(ctx))


def _format_all_commands(root_cli) -> str:
    """Build a full two-level summary tree of all commands and subcommands."""
    lines = [
        "All Milvus CLI commands (run 'help <command> [subcommand]' for options and examples):",
        "",
    ]
    with click.Context(
        root_cli,
        info_name="milvus_cli",
        help_option_names=["-h", "--help"],
        max_content_width=100,
    ) as root_ctx:
        if hasattr(root_cli, "get_categories"):
            sections = root_cli.get_categories(root_ctx)
        else:
            entries = [
                (name, root_cli.get_command(root_ctx, name))
                for name in sorted(root_cli.list_commands(root_ctx))
            ]
            sections = [("Commands", [(n, c) for n, c in entries if c is not None])]

        for category, entries in sections:
            lines.append(f"{category}:")
            for name, cmd in entries:
                short = cmd.get_short_help_str(limit=64)
                lines.append(f"  {name:<30} {short}")
                if isinstance(cmd, click.Group):
                    with click.Context(
                        cmd,
                        info_name=name,
                        parent=root_ctx,
                        help_option_names=["-h", "--help"],
                        max_content_width=100,
                    ) as sub_ctx:
                        for sub_name in sorted(cmd.list_commands(sub_ctx)):
                            sub_cmd = cmd.get_command(sub_ctx, sub_name)
                            if sub_cmd is not None and not sub_cmd.hidden:
                                sub_short = sub_cmd.get_short_help_str(limit=58)
                                lines.append(f"    {sub_name:<28} {sub_short}")
            lines.append("")
    return "\n".join(lines).rstrip()


def _resolve_help_target(root_cli, command_path: tuple[str, ...]):
    """Resolve a command/subcommand path and return (command, context)."""
    active_ctx = click.get_current_context(silent=True)
    ctx_kwargs = {"help_option_names": ["-h", "--help"], "max_content_width": 100}
    if active_ctx is not None and active_ctx.terminal_width:
        ctx_kwargs["terminal_width"] = active_ctx.terminal_width

    cur_cmd = root_cli
    cur_ctx = click.Context(
        root_cli,
        info_name="milvus_cli",
        **ctx_kwargs,
    )
    visited: list[str] = []

    for part in command_path:
        if not isinstance(cur_cmd, click.Group):
            parent_label = " ".join(visited)
            raise click.ClickException(
                f"Command '{parent_label}' has no subcommands (unexpected argument '{part}'). "
                f"Run 'help {parent_label}' for usage."
            )
        sub = cur_cmd.get_command(cur_ctx, part)
        if sub is None:
            matches = difflib.get_close_matches(
                part, cur_cmd.list_commands(cur_ctx), n=3, cutoff=0.5
            )
            hint = f" Did you mean: {', '.join(matches)}?" if matches else ""
            if not visited:
                raise click.ClickException(
                    f"Unknown command '{part}'.{hint} "
                    "Run 'help' or 'help --all' to list available commands."
                )
            parent_label = " ".join(visited)
            raise click.ClickException(
                f"Unknown subcommand '{part}' for '{parent_label}'.{hint} "
                f"Run 'help {parent_label}' to see valid subcommands."
            )
        visited.append(part)
        cur_cmd = sub
        cur_ctx = click.Context(
            sub,
            info_name=sub.name,
            parent=cur_ctx,
            **ctx_kwargs,
        )

    return cur_cmd, cur_ctx


@cli.command("help")
@click.argument("command_path", nargs=-1)
@click.option(
    "-a",
    "--all",
    "show_all",
    is_flag=True,
    default=False,
    help="List all commands and nested subcommands.",
)
def help_cmd(command_path, show_all):
    """
    Show help overview or command details.

    USAGE:
        milvus_cli > help
        milvus_cli > help --all
        milvus_cli > help <command> [subcommand]

    OPTIONS:
        -a, --all    List all top-level commands and nested subcommands

    EXAMPLES:
        # Show categorized command overview
        milvus_cli > help

        # Show full command + subcommand tree
        milvus_cli > help --all

        # Show subcommands of a command group
        milvus_cli > help create

        # Show detailed usage and examples for a leaf command
        milvus_cli > help create collection
        milvus_cli > help connect
    """
    if show_all:
        click.echo(_format_all_commands(cli))
        return

    if not command_path:
        print_help_msg(cli)
        return

    target_cmd, target_ctx = _resolve_help_target(cli, command_path)
    with target_ctx:
        click.echo(target_cmd.get_help(target_ctx))


@cli.command("version")
def version():
    """
    Show the installed Milvus_CLI version.

    USAGE:
        milvus_cli > version

    EXAMPLES:
        milvus_cli > version
    """
    click.echo(f"Milvus_CLI v{getPackageVersion()}")


@cli.command("server_version")
@click.pass_obj
def server_version(obj):
    """
    Get Milvus server version.

    USAGE:
        milvus_cli > server_version

    EXAMPLES:
        milvus_cli > server_version
    """
    try:
        client = obj.connection.get_client()
        if client is None:
            click.echo("No connection. Use 'connect' first.", err=True)
            return
        ver = client.get_server_version()
        click.echo(f"Milvus server version: {ver}")
    except Exception as e:
        click.echo(message=e, err=True)


@cli.command("clear")
def clear():
    """
    Clear the terminal screen.

    USAGE:
        milvus_cli > clear

    EXAMPLES:
        milvus_cli > clear
    """
    click.clear()


def _parse_history_lines(raw_lines: list[str]) -> list[str]:
    """Parse prompt_toolkit FileHistory (and legacy plain/libedit history) lines."""
    entries: list[str] = []
    current_parts: list[str] = []

    for raw in raw_lines:
        line = raw.rstrip("\r\n")
        if not line or line.startswith("_HiStOrY_V2_"):
            continue
        if line == "#" or line.startswith("# "):
            if current_parts:
                entries.append("\n".join(current_parts))
                current_parts = []
            continue
        if line.startswith("+"):
            current_parts.append(line[1:])
        else:
            if current_parts:
                entries.append("\n".join(current_parts))
                current_parts = []
            entries.append(line)

    if current_parts:
        entries.append("\n".join(current_parts))

    return [e for e in entries if e.strip()]


@cli.command("history")
@click.argument("action", required=False, default=None)
def history_cmd(action):
    """
    Show or manage command history.

    USAGE:
        milvus_cli > history          Show last 100 commands
        milvus_cli > history clear    Clear command history

    EXAMPLES:
        milvus_cli > history
        milvus_cli > history clear
    """
    history_path = Path.home() / ".milvus_cli_history"

    if action == "clear":
        try:
            if history_path.exists():
                history_path.unlink()
            click.echo("Command history cleared.")
        except IOError as e:
            click.echo(f"Error clearing history: {e}", err=True)
        return

    if action is not None:
        click.echo(f"Unknown action: {action}. Use 'history' or 'history clear'.", err=True)
        return

    if not history_path.exists():
        click.echo("No command history found.")
        return

    try:
        with open(history_path, "r", encoding="utf-8", errors="replace") as f:
            lines = f.readlines()

        filtered_lines = _parse_history_lines(lines)
        if not filtered_lines:
            click.echo("No command history found.")
            return

        recent = filtered_lines[-100:]
        for i, entry in enumerate(recent, 1):
            click.echo(f"{i:4d}  {entry}")
    except IOError as e:
        click.echo(f"Error reading history: {e}", err=True)


@cli.group("show", no_args_is_help=True)
@click.pass_obj
def show(obj):
    """
    Show resource details, stats, or status.

    USAGE:
        milvus_cli > show <resource> [OPTIONS]

    EXAMPLES:
        milvus_cli > show collection -c my_col
        milvus_cli > show database -db default
        milvus_cli > show loading_progress -c my_col
        milvus_cli > show output
    """
    pass


@show.command("output")
@click.pass_obj
def show_output_format(obj):
    """
    Show current output format setting.

    USAGE:
        milvus_cli > show output

    EXAMPLES:
        milvus_cli > show output
        Current output format: table
    """
    click.echo(f"Current output format: {obj.formatter.format}")


@cli.group("set", no_args_is_help=True)
@click.pass_obj
def set_config(obj):
    """
    Set CLI options (e.g. output format).

    USAGE:
        milvus_cli > set output <table|json|csv>

    EXAMPLES:
        milvus_cli > set output json
    """
    pass


@set_config.command("output")
@click.argument("format", type=click.Choice(["table", "json", "csv"]))
@click.pass_obj
def set_output_format(obj, format):
    """
    Set the global output format for CLI results.

    USAGE:
        milvus_cli > set output <format>

    ARGUMENTS:
        format    Output format: table, json, or csv

    FORMATS:
        table    Display results in formatted ASCII tables (default)
        json     Display results as JSON for scripting/parsing
        csv      Display results as CSV for spreadsheet import

    EXAMPLES:
        milvus_cli > set output json
        milvus_cli > set output table
        milvus_cli > set output csv

    NOTES:
        - Setting persists for the current session only
        - Default format is 'table'
    """
    obj.formatter.format = format
    click.echo(f"Output format set to: {format}")


@cli.group("list", no_args_is_help=True)
@click.pass_obj
def getList(obj):
    """
    List collections, databases, RBAC, etc.

    USAGE:
        milvus_cli > list <resource> [OPTIONS]

    EXAMPLES:
        milvus_cli > list collections
        milvus_cli > list databases
        milvus_cli > list indexes -c my_col
    """
    pass


@cli.group("rename", no_args_is_help=True)
@click.pass_obj
def rename(obj):
    """
    Rename a collection.

    USAGE:
        milvus_cli > rename collection -old <old_name> -new <new_name>
    """
    pass


@cli.group("create", no_args_is_help=True)
@click.pass_obj
def create(obj):
    """
    Create collections, databases, indexes, etc.

    USAGE:
        milvus_cli > create <resource> [OPTIONS]

    EXAMPLES:
        milvus_cli > create database -db analytics
        milvus_cli > create collection --schema-file schema.json
        milvus_cli > create index
    """
    pass


@cli.group("grant", no_args_is_help=True)
@click.pass_obj
def grant(obj):
    """
    Grant roles, privileges, or groups.

    USAGE:
        milvus_cli > grant <role|privilege|privilege_v2|privilege_group> [OPTIONS]
    """
    pass


@cli.group("revoke", no_args_is_help=True)
@click.pass_obj
def revoke(obj):
    """
    Revoke roles, privileges, or groups.

    USAGE:
        milvus_cli > revoke <role|privilege|privilege_v2|privilege_group> [OPTIONS]
    """
    pass


@cli.group("load", no_args_is_help=True)
@click.pass_obj
def load(obj):
    """
    Load a collection or partition into memory.

    USAGE:
        milvus_cli > load <collection|partition> [OPTIONS]
    """
    pass


@cli.group("release", no_args_is_help=True)
@click.pass_obj
def release(obj):
    """
    Release a loaded collection or partition.

    USAGE:
        milvus_cli > release <collection|partition> [OPTIONS]
    """
    pass


@cli.group("delete", no_args_is_help=True)
@click.pass_obj
def delete(obj):
    """
    Delete collections, databases, IDs, etc.

    USAGE:
        milvus_cli > delete <resource> [OPTIONS]

    EXAMPLES:
        milvus_cli > delete collection -c my_col
        milvus_cli > delete ids -c my_col -id 1,2
    """
    pass


@cli.group("use", no_args_is_help=True)
@click.pass_obj
def use(obj):
    """
    Switch the active database.

    USAGE:
        milvus_cli > use database -db <db_name>
    """
    pass


@cli.group("insert", no_args_is_help=True)
@click.pass_obj
def insert(obj):
    """
    Insert entities from file or prompt.

    USAGE:
        milvus_cli > insert <file|row> [OPTIONS]
    """
    pass


@cli.group("alter", no_args_is_help=True)
@click.pass_obj
def alter(obj):
    """
    Alter collection, field, database, or index.

    USAGE:
        milvus_cli > alter <collection_properties|collection_field|database|index_properties> [OPTIONS]
    """
    pass


@cli.group("update", no_args_is_help=True)
@click.pass_obj
def update(obj):
    """
    Update user password or resource group.

    USAGE:
        milvus_cli > update <password|resource_group> [OPTIONS]
    """
    pass


@cli.group("transfer", no_args_is_help=True)
@click.pass_obj
def transfer(obj):
    """
    Transfer replicas between resource groups.

    USAGE:
        milvus_cli > transfer replica [OPTIONS]
    """
    pass


def _request_exit() -> None:
    global _quit_app
    _quit_app = True


@cli.command("exit")
def exit_app():
    """
    Exit Milvus CLI.

    USAGE:
        milvus_cli > exit

    EXAMPLES:
        milvus_cli > exit
    """
    _request_exit()


@cli.command("quit")
def quit_app():
    """
    Exit Milvus CLI (alias for 'exit').

    USAGE:
        milvus_cli > quit

    EXAMPLES:
        milvus_cli > quit
    """
    _request_exit()


_quit_app = False  # global flag
comp = None  # Initialize later with CLI instance


def runCliPrompt(argv=None):
    """Run CLI in one-shot mode (when arguments are passed) or interactive REPL mode."""
    global comp, _quit_app
    args = sys.argv[1:] if argv is None else list(argv)

    if args in (["--version"], ["-V"]):
        click.echo(f"Milvus_CLI v{getPackageVersion()}")
        return
    if args in (["--help"], ["-h"]):
        print_help_msg(cli)
        return
    if args:
        try:
            cli.main(args=args, prog_name="milvus_cli", standalone_mode=True)
        except SystemExit as exc:
            if exc.code not in (0, None):
                raise
        return

    _quit_app = False
    try:
        print(WELCOME_MSG)

        # Get the shared MilvusClientCli instance
        from .init_client_cli import get_milvus_cli_obj

        milvus_obj = get_milvus_cli_obj()

        # Initialize completer with CLI instance and MilvusCli object
        comp = Completer(cli_instance=cli, milvus_cli_obj=milvus_obj)

        # Setup prompt_toolkit session with history, syntax highlighting and completion
        history_path = Path.home() / ".milvus_cli_history"
        session = PromptSession(
            history=FileHistory(str(history_path)),
            lexer=MilvusLexer(),
            completer=MilvusCompleter(comp),
            style=milvus_style,
            complete_while_typing=False,
        )

        while not _quit_app:
            try:
                astr = session.prompt("milvus_cli > ")
            except (KeyboardInterrupt, EOFError):
                print()  # Print newline after ^C or ^D
                break

            if not astr.strip():
                continue

            try:
                tokens = shlex.split(astr)
            except ValueError as ve:
                click.echo(message=f"Invalid command syntax: {ve}", err=True)
                continue

            if not tokens:
                continue

            try:
                cli(tokens, prog_name="milvus_cli")
            except SystemExit:
                continue
            except ParameterException as pe:
                click.echo(message=f"{str(pe)}", err=True)
            except ConnectException as ce:
                click.echo(
                    message=f"Connect to Milvus failed: {str(ce)}\nPlease check your connection.",
                    err=True,
                )
            except Exception as e:
                click.echo(message=f"Error occurred!\n{str(e)}", err=True)

        print(EXIT_MSG)
    except (KeyboardInterrupt, EOFError):
        print(EXIT_MSG)
        sys.exit(0)
