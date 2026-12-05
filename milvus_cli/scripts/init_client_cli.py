import difflib
import inspect
import re
import textwrap
import click

from ..CliClient import MilvusClientCli

# Global CLI instance to maintain state across command calls
_global_cli_instance = None


def get_milvus_cli_obj():
    """Get the global MilvusClientCli instance."""
    global _global_cli_instance
    if _global_cli_instance is None:
        _global_cli_instance = MilvusClientCli()
    return _global_cli_instance


COMMAND_CATEGORIES = [
    (
        "Connection & Session",
        [
            "connect",
            "disconnect",
            "use",
            "set",
            "server_version",
            "version",
            "history",
            "clear",
            "help",
            "exit",
            "quit",
        ],
    ),
    (
        "Browse & Inspect",
        [
            "list",
            "show",
            "has_collection",
            "get",
            "search",
            "hybrid_search",
            "query",
            "query_iterator",
            "search_iterator",
            "run_analyzer",
        ],
    ),
    (
        "Schema & Lifecycle",
        [
            "create",
            "delete",
            "rename",
            "alter",
            "update",
            "load",
            "release",
            "refresh_load",
            "flush",
            "flush_all",
            "compact",
            "optimize",
            "truncate",
            "wait_for_index",
            "add_collection_field",
            "drop_collection_field",
            "add_collection_function",
            "drop_collection_function",
        ],
    ),
    (
        "Data & Files",
        [
            "insert",
            "upsert",
            "bulk_insert",
            "add_file_resource",
            "remove_file_resource",
            "list_file_resources",
        ],
    ),
    (
        "Access & Cluster",
        [
            "grant",
            "revoke",
            "transfer",
            "get_replicate_configuration",
            "update_replicate_configuration",
        ],
    ),
]

_STRUCTURED_LINE_RE = re.compile(r"^\s*(?:[-*]|#|\d+\.|[{}\[\]])")


def _write_formatted_help(help_text: str, formatter: click.HelpFormatter) -> None:
    """Render help text while preserving indented/structured blocks verbatim."""
    body = help_text.partition("\f")[0]
    cleaned = inspect.cleandoc(body)
    if not cleaned:
        return

    formatter.write_paragraph()
    with formatter.indentation():
        indent_prefix = " " * formatter.current_indent
        wrap_width = max(20, formatter.width - formatter.current_indent)
        prose_buf: list[str] = []

        def flush_prose() -> None:
            if not prose_buf:
                return
            wrapped = textwrap.fill(" ".join(prose_buf), width=wrap_width)
            for wline in wrapped.splitlines():
                formatter.write(f"{indent_prefix}{wline}\n")
            prose_buf.clear()

        for line in cleaned.splitlines():
            stripped = line.strip()
            if not stripped:
                flush_prose()
                formatter.write("\n")
                continue

            is_structured = (
                line[:1].isspace()
                or stripped.endswith(":")
                or bool(_STRUCTURED_LINE_RE.match(line))
            )
            if is_structured:
                flush_prose()
                formatter.write(f"{indent_prefix}{line}\n")
            else:
                prose_buf.append(stripped)

        flush_prose()


def _truncate_short_help(text: str, limit: int) -> str:
    """Truncate a single-line summary cleanly without triggering Click 9 deprecation warnings."""
    line = " ".join(text.split())
    if len(line) <= limit:
        return line
    if limit <= 3:
        return line[:limit]
    return line[: limit - 3].rstrip() + "..."


def _first_line_short_help(help_text: str | None, limit: int) -> str:
    """Return a clean one-line summary without leaking Example/Usage lines."""
    if not help_text:
        return ""
    body = help_text.partition("\f")[0]
    cleaned = inspect.cleandoc(body)
    if not cleaned:
        return ""
    first_line = cleaned.splitlines()[0].strip()
    return _truncate_short_help(first_line, limit)


class MilvusCommand(click.Command):
    """Click Command preserving structured examples and option tables."""

    def get_short_help_str(self, limit: int = 45) -> str:
        if self.short_help:
            return _truncate_short_help(self.short_help, limit)
        return _first_line_short_help(self.help, limit)

    def format_help_text(self, ctx: click.Context, formatter: click.HelpFormatter) -> None:
        if self.help:
            _write_formatted_help(self.help, formatter)
        if self.deprecated:
            formatter.write_paragraph()
            formatter.write_text("(Deprecated)")


class MilvusGroup(click.Group):
    """Click Group preserving structured help and adding typo suggestions."""

    command_class = MilvusCommand

    def get_short_help_str(self, limit: int = 45) -> str:
        if self.short_help:
            return _truncate_short_help(self.short_help, limit)
        return _first_line_short_help(self.help, limit)

    def format_help_text(self, ctx: click.Context, formatter: click.HelpFormatter) -> None:
        if self.help:
            _write_formatted_help(self.help, formatter)
        if self.deprecated:
            formatter.write_paragraph()
            formatter.write_text("(Deprecated)")

    def resolve_command(self, ctx: click.Context, args: list[str]):
        try:
            return super().resolve_command(ctx, args)
        except click.UsageError as exc:
            if (
                args
                and not args[0].startswith("-")
                and "No such command" in exc.format_message()
            ):
                cmd_name = args[0]
                matches = difflib.get_close_matches(
                    cmd_name, self.list_commands(ctx), n=3, cutoff=0.5
                )
                msg = f"No such command '{cmd_name}'."
                if matches:
                    msg += f" Did you mean: {', '.join(matches)}?"
                if ctx.parent is None:
                    msg += " Run 'help' to see available commands."
                else:
                    path = ctx.command_path.strip()
                    if path.startswith("milvus_cli "):
                        path = path[len("milvus_cli ") :]
                    msg += f" Run 'help {path}' or '{path} --help' to see subcommands."
                raise click.UsageError(msg, ctx=ctx) from exc
            raise


MilvusGroup.group_class = MilvusGroup


class CategorizedMilvusGroup(MilvusGroup):
    """Root CLI group rendering commands grouped by workflow category."""

    group_class = MilvusGroup

    def get_categories(self, ctx: click.Context) -> list[tuple[str, list[click.Command]]]:
        registered = set(self.list_commands(ctx))
        seen: set[str] = set()
        sections: list[tuple[str, list[click.Command]]] = []

        for category, names in COMMAND_CATEGORIES:
            entries: list[tuple[str, click.Command]] = []
            for name in names:
                if name in registered and name not in seen:
                    cmd = self.get_command(ctx, name)
                    if cmd is not None and not cmd.hidden:
                        entries.append((name, cmd))
                        seen.add(name)
            if entries:
                sections.append((category, entries))

        remaining = sorted(registered - seen)
        other_entries: list[tuple[str, click.Command]] = []
        for name in remaining:
            cmd = self.get_command(ctx, name)
            if cmd is not None and not cmd.hidden:
                other_entries.append((name, cmd))
        if other_entries:
            sections.append(("Other Commands", other_entries))

        return sections

    def format_commands(self, ctx: click.Context, formatter: click.HelpFormatter) -> None:
        sections = self.get_categories(ctx)
        if not sections:
            return

        all_names = [name for _, entries in sections for name, _ in entries]
        max_len = max((len(n) for n in all_names), default=0)
        limit = max(30, formatter.width - 6 - max_len)

        for category, entries in sections:
            rows = [
                (name, cmd.get_short_help_str(limit=limit))
                for name, cmd in entries
            ]
            with formatter.section(category):
                formatter.write_dl(rows)

    def format_epilog(self, ctx: click.Context, formatter: click.HelpFormatter) -> None:
        super().format_epilog(ctx, formatter)
        with formatter.section("Tips"):
            formatter.write_dl(
                [
                    ("help <command> [subcommand]", "Show detailed help and examples"),
                    ("help --all", "List all commands and subcommands"),
                    ("<command> -h / --help", "Show options for any command"),
                    ("Tab", "Auto-complete commands, subcommands, and names"),
                    ("exit / quit / Ctrl+D", "Exit Milvus CLI"),
                ]
            )


@click.group(
    cls=CategorizedMilvusGroup,
    no_args_is_help=False,
    add_help_option=True,
    invoke_without_command=True,
    context_settings={"help_option_names": ["-h", "--help"], "max_content_width": 100},
)
@click.pass_context
def cli(ctx):
    """Interactive command-line interface for Milvus (MilvusClient API)."""
    ctx.obj = get_milvus_cli_obj()
