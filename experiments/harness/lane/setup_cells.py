#!/usr/bin/env python3
"""Create what SRW needs to run the cells' jobs: one shared project, per cell the connector the agent sees
as `graph` (the cell's MCP wrapper with the cell's key) and the connector it sees as `run-query-env` (the
two variables of `run_query` in the workspace), and the thesis's workspace template
(`../workspace/template.yaml`, applied as it stands: the image the repository's workflow published, pinned
by its digest, and the resources).

    SRW_SETUP_TOKEN=... python3 setup_cells.py [--host 10.42.0.1] [--member email[:role]] [cell ...]

Since SRW 0.5.0 (6 December 2026) one account carries every cell: a connector has a name of its own and a
`tool_name`, the name the agent is told (in its tool names, mcp__graph__cypher or mcp__graph__sparql, and
in the README of its folder). Every cell's connectors share the same tool names, so what the agent sees is
the same in every cell. A job gets exactly the connectors it names (`datasource_ids`), so the cells can
share one project; the job file names the cell's two.

The project's name is neutral and the same for every cell, because SRW writes it into the README of the
agent's folder. The connectors' descriptions stay empty for the same reason.

Setting up needs a token with the scopes `admin` (projects, connectors, members) and `resources:write`
(the template); the runs themselves need only `jobs:read` and `jobs:write`. The set-up token is read from
the environment (SRW_SETUP_TOKEN), so it is never written to a file here; without it, SRW_TOKEN of
deploy/pilot/run/srw.env is tried.

Writes deploy/pilot/run/setup/project.json and setup/<cell>.json (the ids). What already has its file is
left alone.
"""

from __future__ import annotations

import argparse
import json
import os
import re
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from common import CELLS_JSON, PILOT_RUN, SRW_ENV, SrwClient, key_of_cell  # noqa: E402

TEMPLATE_SOURCE = (Path(__file__).resolve().parents[1] / "workspace" / "template.yaml").read_text(encoding="utf-8")
TEMPLATE = re.search(r"^  name: (\S+)$", TEMPLATE_SOURCE, re.M).group(1)
WORKSPACE_IMAGE = re.search(r"^    image: (\S+)$", TEMPLATE_SOURCE, re.M).group(1)
PROJECT_NAME = "knowledge-graph"
SETUP = PILOT_RUN / "setup"


def ok(code: int, answer, what: str):
    if code not in (200, 201):
        raise SystemExit(f"{what}: {code} {answer}")
    return answer


def ensure_project(client: SrwClient, members: list[tuple[str, str]]) -> dict:
    target = SETUP / "project.json"
    if target.exists():
        return json.loads(target.read_text(encoding="utf-8"))
    me = ok(*client.call("GET", "/auth/me"), "who am I")["user"]
    project = ok(*client.call("POST", "/projects", {"user_id": me["id"], "name": PROJECT_NAME, "description": ""}),
                 "project not created")
    added = []
    for email, role in members:
        users = ok(*client.call("GET", "/users"), "users not listed")
        users = users.get("users", users) if isinstance(users, dict) else users
        match = [user for user in users if str(user.get("email", "")).lower() == email.lower()]
        if len(match) != 1:
            raise SystemExit(f"member {email}: {len(match)} logins with that email")
        ok(*client.call("POST", f"/projects/{project['id']}/members", {"user_id": match[0]["id"], "role": role}),
           f"member {email} not added")
        added.append({"email": email, "role": role})
    applied = ok(*client.call("POST", "/manifests/apply", {"source": TEMPLATE_SOURCE}), "workspace template not applied")
    out = {"project_id": project["id"], "name": PROJECT_NAME, "owner": me["email"], "members": added,
           "template": TEMPLATE, "workspace_image": WORKSPACE_IMAGE, "template_applied": applied}
    SETUP.mkdir(exist_ok=True)
    target.write_text(json.dumps(out, indent=1) + "\n", encoding="utf-8")
    return out


def ensure_cell(client: SrwClient, project: dict, cell: dict, host: str, tool_port: int) -> dict:
    target = SETUP / f"{cell['id']}.json"
    if target.exists():
        return json.loads(target.read_text(encoding="utf-8"))
    key = key_of_cell(cell["id"])
    mcp = ok(*client.call("POST", "/datasources", {
        "name": f"{cell['id']}-graph", "tool_name": "graph", "type": "mcp",
        "description": "",          # the workspace README shows it to the agent: nothing about the cell or the study
        "connection_url": f"http://{host}:{cell['mcp_port']}/mcp",
        "credentials": {"transport": "http", "auth": {"type": "headers", "headers": {"X-Tool-Key": key}}},
    }), f"{cell['id']}: connector graph not created")
    env = ok(*client.call("POST", "/datasources", {
        "name": f"{cell['id']}-run-query-env", "tool_name": "run-query-env", "type": "credentials",
        "description": "",
        "credentials": {"env_vars": {"RUN_QUERY_URL": f"http://{host}:{tool_port}/cells/{cell['id']}/tool", "RUN_QUERY_KEY": key}},
    }), f"{cell['id']}: connector run-query-env not created")
    for datasource in (mcp, env):           # linked, so that both members see them in the project
        ok(*client.call("POST", f"/projects/{project['project_id']}/datasources/{datasource['id']}"),
           f"{cell['id']}: connector {datasource['id']} not linked to the project")
    out = {"cell": cell["id"], "project_id": project["project_id"], "mcp_id": mcp["id"], "env_id": env["id"],
           "mcp_url": f"http://{host}:{cell['mcp_port']}/mcp", "template": TEMPLATE, "workspace_image": WORKSPACE_IMAGE}
    target.write_text(json.dumps(out, indent=1) + "\n", encoding="utf-8")
    return out


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("cells", nargs="*")
    parser.add_argument("--host", default=os.environ.get("PILOT_HOST", "10.42.0.1"),
                        help="the address SRW's pods reach the bundle by")
    parser.add_argument("--member", action="append", default=[],
                        help="email[:role] of a login to add to the project (role editor unless given)")
    args = parser.parse_args()
    token = os.environ.get("SRW_SETUP_TOKEN") or SRW_ENV["SRW_TOKEN"]
    client = SrwClient(token)
    members = [(item.split(":")[0], item.split(":")[1] if ":" in item else "editor") for item in args.member]
    project = ensure_project(client, members)
    print(json.dumps({key: value for key, value in project.items() if key != "template_applied"}))
    config = json.loads(CELLS_JSON.read_text(encoding="utf-8"))
    cells = [cell for cell in config["cells"] if cell.get("enabled") and (not args.cells or cell["id"] in args.cells)]
    for cell in cells:
        print(json.dumps(ensure_cell(client, project, cell, args.host, config["tool_port"])))
    return 0


if __name__ == "__main__":
    sys.exit(main())
