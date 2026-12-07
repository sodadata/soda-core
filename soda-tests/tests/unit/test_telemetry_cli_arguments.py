"""CLI telemetry sends which flags a command got, the values of switches, choices and numbers, and a count of values
for every other flag, so no free text the user typed."""

from __future__ import annotations

import argparse
import json
import sys
from argparse import ArgumentParser, _SubParsersAction
from pathlib import Path

import duckdb
import pytest
from soda_core.cli.cli import create_cli_parser, get_or_create_command_parser
from soda_core.contracts.api import verify_contract_locally
from soda_core.telemetry.soda_telemetry import describe_cli_arguments

CANARY: str = "CANARY"


def _command_parsers(parser: ArgumentParser, path: tuple[str, ...] = ()):
    """Each command's parser with the words that select it, such as ('contract', 'verify')."""
    subcommands = [action for action in parser._actions if isinstance(action, _SubParsersAction)]
    if not subcommands and path:
        yield path, parser
    for action in subcommands:
        for name, subparser in action.choices.items():
            yield from _command_parsers(subparser, (*path, name))


def _every_option(parser: ArgumentParser) -> tuple[list[str], list[str]]:
    """A command line giving every option of ``parser``: a CANARY value for each free-text one, a valid value for the
    rest. Returns it with the dests of the free-text options."""
    argv: list[str] = []
    free_text: list[str] = []
    for action in parser._actions:
        if not action.option_strings or action.default is argparse.SUPPRESS:
            continue
        argv.append(action.option_strings[0])
        if action.nargs == 0:
            continue
        if action.choices is not None:
            argv.append(str(next(iter(action.choices))))
        elif action.type is int:
            argv.append("1")
        else:
            argv.append(f"{CANARY}_{action.dest}")
            free_text.append(action.dest)
    return argv, free_text


COMMANDS = list(_command_parsers(create_cli_parser()))


def test_every_command_is_covered():
    assert ("contract", "verify") in [path for path, _ in COMMANDS]
    assert ("request", "transition") in [path for path, _ in COMMANDS]


@pytest.mark.parametrize("path, command_parser", COMMANDS, ids=[" ".join(path) for path, _ in COMMANDS])
def test_every_flag_of_every_command_is_named_but_no_typed_value_is_sent(path, command_parser):
    parser = create_cli_parser()
    options, free_text = _every_option(command_parser)

    attributes = describe_cli_arguments(parser, parser.parse_args([*path, *options]))

    assert CANARY not in json.dumps(attributes)
    for dest in free_text:
        assert dest in attributes["cli__flags"]
        assert attributes[f"cli__{dest}__count"] == 1


def _parser() -> ArgumentParser:
    parser = create_cli_parser()
    command_parser = get_or_create_command_parser(parser, "widget", "scan", help_str="Scan it")
    command_parser.add_argument("--path", type=str)
    command_parser.add_argument("--paths", type=str, nargs="+", default=[])
    command_parser.add_argument("--tag", action="append")
    command_parser.add_argument("--dry-run", action="store_true")
    command_parser.add_argument("--no-wait", dest="wait", action="store_false")
    command_parser.add_argument("--minutes", type=int, default=60)
    command_parser.add_argument("--mode", type=str, choices=["fast", "full"])
    command_parser.add_argument("--label", type=str, default="widget")
    return parser


def _describe(argv: str) -> dict:
    parser = _parser()
    return describe_cli_arguments(parser, parser.parse_args(argv.split()))


def test_the_command_is_sent_by_name():
    attributes = _describe("widget scan")

    assert attributes == {"cli__resource": "widget", "cli__command": "scan", "cli__flags": []}


def test_switches_ints_and_choices_are_sent_as_values():
    attributes = _describe("widget scan --dry-run --no-wait --minutes 5 --mode full")

    assert attributes["cli__dry_run"] is True
    assert attributes["cli__wait"] is False
    assert attributes["cli__minutes"] == 5
    assert attributes["cli__mode"] == "full"
    assert attributes["cli__flags"] == ["dry_run", "wait", "minutes", "mode"]


def test_free_text_is_sent_as_a_count_of_values():
    attributes = _describe("widget scan --path secret.yml --paths a.yml b.yml c.yml --tag x --tag y --label mine")

    assert attributes == {
        "cli__resource": "widget",
        "cli__command": "scan",
        "cli__path__count": 1,
        "cli__paths__count": 3,
        "cli__tag__count": 2,
        "cli__label__count": 1,
        "cli__flags": ["path", "paths", "tag", "label"],
    }


def test_a_value_outside_the_choices_is_sent_as_a_count():
    parser = _parser()
    args = parser.parse_args("widget scan".split())
    args.mode = "secret"

    attributes = describe_cli_arguments(parser, args)

    assert attributes["cli__mode__count"] == 1
    assert "cli__mode" not in attributes


def test_a_flag_left_at_its_default_is_not_sent():
    attributes = _describe("widget scan --minutes 60")

    assert attributes["cli__flags"] == []


@pytest.fixture
def canary_files(tmp_path: Path) -> dict[str, str]:
    directory = tmp_path / f"{CANARY}_folder"
    directory.mkdir()
    database_path = directory / f"{CANARY}.duckdb"
    connection = duckdb.connect(str(database_path))
    connection.execute(f"CREATE TABLE main.{CANARY}_table (id INTEGER)")
    connection.execute(f"INSERT INTO main.{CANARY}_table VALUES (1)")
    connection.close()
    (directory / "contract.yml").write_text(
        f"dataset: {CANARY}_ds/{CANARY}/main/{CANARY}_table\ncolumns:\n  - name: id\nchecks:\n  - row_count:\n"
    )
    (directory / "data_source.yml").write_text(
        f"type: duckdb\nname: {CANARY}_ds\nconnection:\n  database: {json.dumps(str(database_path))}\n"
    )
    return {
        "contract": str(directory / "contract.yml"),
        "data_source": str(directory / "data_source.yml"),
        "missing": str(directory / f"{CANARY}_missing" / "data_source.yml"),
    }


def _sent(telemetry_spans) -> str:
    return "".join(span.to_json() for span in telemetry_spans.get_finished_spans())


def _soda(monkeypatch, *argv: str) -> None:
    from soda_core.cli.cli import execute

    # execute() would otherwise reset logging for every test that runs after this one.
    monkeypatch.setattr("soda_core.cli.cli._configure_logging", lambda verbose: None)
    monkeypatch.setattr(sys, "argv", ["soda", *argv])
    with pytest.raises(SystemExit):
        execute()


def test_a_cli_verify_sends_no_path_dataset_variable_or_filter(telemetry_spans, canary_files, monkeypatch):
    contract, data_source = canary_files["contract"], canary_files["data_source"]

    # One run that verifies, and one with every free-text flag of verify, which stops at an error.
    _soda(
        monkeypatch, "contract", "verify", "-c", contract, "-ds", data_source, "--set", f"{CANARY}_KEY={CANARY}_SECRET"
    )
    # fmt: off
    _soda(
        monkeypatch, "contract", "verify", "-c", contract, "-ds", data_source,
        "-d", f"{CANARY}_ds/{CANARY}/main/{CANARY}_table", "--set", f"{CANARY}_KEY={CANARY}_SECRET",
        "-cf", f"column={CANARY}_column", "-cp", f"{CANARY}_check_path",
    )
    # fmt: on

    verified, errored = telemetry_spans.get_finished_spans()
    assert verified.attributes["result__checks_count"] == 1
    assert errored.status.status_code.name == "ERROR"
    assert errored.attributes["cli__set__count"] == 1
    assert CANARY not in _sent(telemetry_spans)


def test_python_api_calls_send_no_path_or_name(telemetry_spans, canary_files):
    verify_contract_locally(
        data_source_file_path=canary_files["data_source"], contract_file_path=canary_files["contract"]
    )
    with pytest.raises(Exception):
        verify_contract_locally(
            data_source_file_path=canary_files["missing"], contract_file_path=canary_files["contract"]
        )

    assert len(telemetry_spans.get_finished_spans()) == 2
    assert CANARY not in _sent(telemetry_spans)
