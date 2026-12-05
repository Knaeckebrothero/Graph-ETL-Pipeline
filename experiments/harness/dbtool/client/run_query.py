#!/usr/bin/env python3
"""run_query: the tool of this task's graph, from a script or the shell.

The same tool as the tool call: the same inputs, the same answers, and every write checked the same
way. A statement is in the language of the graph, as the task names it.

Python:
    from run_query import run_query
    answer = run_query("<statement that reads>")
    answer = run_query("<statement that writes>",
                       passage="the words of the unit the write rests on, copied exactly",
                       locator="where in the unit they stand")
    answer["status"]      # result | stored | rejected | already_present | error | refused
    answer = run_query("<corrected statement>", passage="...", id=answer["id"])   # a correction

    parameters={"name": value, ...} passes values for $name in the statement, where the language
    has parameters (Cypher has, SPARQL has not).

Shell:
    run_query '<statement>'
    run_query --passage '...' --locator '...' '<statement>'
    run_query --param name='"a text"' --param rows='[{"a": 1}, {"a": 2}]' '<statement>'
    run_query --file statement.txt --params-file values.json --passage '...'
    run_query - < statement.txt

The command prints the answer as JSON and ends with 0 for result, stored and already_present, and
with 1 for rejected, error and refused.

Standard library only. RUN_QUERY_URL is the address of the tool for this workspace, RUN_QUERY_KEY
its key; both are set in the workspace.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import urllib.error
import urllib.request

FINE = ("result", "stored", "already_present")


def run_query(statement, parameters=None, passage=None, locator=None, id=None, timeout=120):
    """Run one statement. Returns the tool's answer as a dict; never raises for a rejected or failed statement."""
    url = os.environ.get("RUN_QUERY_URL")
    if not url:
        return {"status": "error", "message": "RUN_QUERY_URL is not set: this workspace has no database tool."}
    body = {"statement": statement}
    for name, value in (("parameters", parameters), ("passage", passage), ("locator", locator), ("id", id)):
        if value is not None:
            body[name] = value
    headers = {"Content-Type": "application/json", "X-Tool-Via": "workspace"}   # the record tells it from the tool call
    if os.environ.get("RUN_QUERY_KEY"):
        headers["X-Tool-Key"] = os.environ["RUN_QUERY_KEY"]
    try:
        data = json.dumps(body, ensure_ascii=False).encode("utf-8")
    except (TypeError, ValueError) as error:
        return {"status": "error", "message": f"the parameters cannot be written as JSON: {error}"}
    request = urllib.request.Request(url, data=data, method="POST", headers=headers)
    try:
        with urllib.request.urlopen(request, timeout=timeout) as response:
            return json.loads(response.read().decode("utf-8"))
    except urllib.error.HTTPError as error:
        try:
            return json.loads(error.read().decode("utf-8"))
        except ValueError:
            return {"status": "error", "message": f"the database tool answered {error.code}"}
    except (urllib.error.URLError, TimeoutError, OSError) as error:
        return {"status": "error", "message": f"the database tool cannot be reached: {error}"}


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(prog="run_query", description=__doc__.split("\n\n", 1)[1],
                                     formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("statement", nargs="?", help="the statement; '-' reads it from standard input")
    parser.add_argument("--file", help="read the statement from this file")
    parser.add_argument("--param", action="append", default=[], metavar="NAME=JSON",
                        help="one parameter; the value is JSON (a bare word is taken as text)")
    parser.add_argument("--params-file", help="a JSON file with all parameters as one object")
    parser.add_argument("--passage", help="the passage of the unit a write rests on")
    parser.add_argument("--locator", help="where in the unit the passage stands (section, row)")
    parser.add_argument("--id", help="the id the tool returned for this write, when this is a correction")
    args = parser.parse_args(argv)

    if args.file:
        with open(args.file, encoding="utf-8") as handle:
            statement = handle.read()
    elif args.statement == "-":
        statement = sys.stdin.read()
    elif args.statement:
        statement = args.statement
    else:
        parser.error("give a statement, '-' or --file")
    parameters = {}
    if args.params_file:
        with open(args.params_file, encoding="utf-8") as handle:
            parameters.update(json.load(handle))
    for item in args.param:
        name, separator, value = item.partition("=")
        if not separator:
            parser.error(f"--param takes NAME=JSON, not {item!r}")
        try:
            parameters[name] = json.loads(value)
        except ValueError:
            parameters[name] = value
    answer = run_query(statement, parameters or None, args.passage, args.locator, args.id)
    print(json.dumps(answer, ensure_ascii=False, indent=1))
    return 0 if answer.get("status") in FINE else 1


if __name__ == "__main__":
    sys.exit(main())
