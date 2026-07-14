"""
Knowledge Graph Builder
Loads all parsed Informatica JSON files and builds a NetworkX DiGraph.

Node types:   source, target, transformation, mapping, session,
              workflow, worklet, command, parameter, connection, shortcut
Edge types:   FLOWS_TO, CONTAINS, RUNS, PART_OF, DEPENDS_ON,
              REFERENCES, USES_PARAM, USES_CONNECTION
"""

import json
import networkx as nx
from pathlib import Path


# ─── node ID helpers ─────────────────────────────────────────────────────────

def nid(*parts) -> str:
    return "::".join(str(p) for p in parts)


# ─── entity adders ───────────────────────────────────────────────────────────

def _add_source(G: nx.DiGraph, src: dict, folder: str):
    node = nid("source", src["name"])
    G.add_node(node,
        node_type="source",
        name=src["name"],
        db_type=src["db_type"],
        db_name=src["db_name"],
        owner=src["owner"],
        fields=src["fields"],
        folder=folder,
    )
    return node


def _add_target(G: nx.DiGraph, tgt: dict, folder: str):
    node = nid("target", tgt["name"])
    G.add_node(node,
        node_type="target",
        name=tgt["name"],
        db_type=tgt["db_type"],
        fields=tgt["fields"],
        folder=folder,
    )
    return node


def _transform_props(t: dict) -> dict:
    return {
        "transform_type":      t.get("type", ""),
        "reusable":            t.get("reusable", False),
        "fields":              t.get("fields", []),
        "groups":              t.get("groups", []),
        "table_attributes":    t.get("table_attributes", {}),
        "sql_override":        t.get("sql_override"),
        "source_filter":       t.get("source_filter"),
        "user_defined_join":   t.get("user_defined_join"),
        "pre_sql":             t.get("pre_sql"),
        "post_sql":            t.get("post_sql"),
        "select_distinct":     t.get("select_distinct", False),
        "lookup_table":        t.get("lookup_table"),
        "lookup_condition":    t.get("lookup_condition"),
        "lookup_sql_override": t.get("lookup_sql_override"),
        "lookup_caching":      t.get("lookup_caching", False),
        "lookup_connection":   t.get("lookup_connection"),
        "filter_condition":    t.get("filter_condition"),
        "update_strategy_expr": t.get("update_strategy_expr"),
        "pushdown_opt":        t.get("pushdown_opt"),
    }


def _add_mapping(G: nx.DiGraph, mapping: dict, folder: str):
    m_nid = nid("mapping", mapping["name"])
    G.add_node(m_nid,
        node_type="mapping",
        name=mapping["name"],
        description=mapping.get("description", ""),
        is_valid=mapping.get("is_valid", True),
        parameters=mapping.get("parameters", []),
        folder=folder,
    )

    # Build instance name → (graph_node_id, instance_type) lookup for CONNECTOR wiring
    inst_map: dict[str, tuple[str, str]] = {}

    for inst in mapping.get("instances", []):
        iname = inst["name"]
        itype = inst["transformation_type"]
        if itype == "Source Definition":
            inst_map[iname] = (nid("source", inst["transformation_name"]), "source")
        elif itype == "Target Definition":
            inst_map[iname] = (nid("target", inst["transformation_name"]), "target")
        else:
            inst_map[iname] = (nid("transform", mapping["name"], iname), "transformation")

    # Inline transformation nodes
    for t in mapping.get("transformations", []):
        t_nid = nid("transform", mapping["name"], t["name"])
        G.add_node(t_nid,
            node_type="transformation",
            name=t["name"],
            mapping_name=mapping["name"],
            folder=folder,
            **_transform_props(t),
        )
        G.add_edge(m_nid, t_nid, edge_type="CONTAINS")
        inst_map[t["name"]] = (t_nid, "transformation")

    # FLOWS_TO edges from CONNECTORs
    for conn in mapping.get("connectors", []):
        from_entry = inst_map.get(conn["from_instance"])
        to_entry   = inst_map.get(conn["to_instance"])
        if from_entry and to_entry:
            G.add_edge(
                from_entry[0], to_entry[0],
                edge_type="FLOWS_TO",
                from_field=conn["from_field"],
                to_field=conn["to_field"],
                from_instance=conn["from_instance"],
                to_instance=conn["to_instance"],
                from_instance_type=conn["from_instance_type"],
                to_instance_type=conn["to_instance_type"],
                mapping_name=mapping["name"],
            )

    # REFERENCES edge: Lookup → its lookup table (target node)
    for t in mapping.get("transformations", []):
        if t.get("lookup_table"):
            t_nid = nid("transform", mapping["name"], t["name"])
            lkp_nid = nid("target", t["lookup_table"])
            if G.has_node(lkp_nid):
                G.add_edge(t_nid, lkp_nid, edge_type="REFERENCES", mapping_name=mapping["name"])

    # USES_PARAM edges
    for param in mapping.get("parameters", []):
        p_nid = nid("parameter", param["name"])
        if not G.has_node(p_nid):
            G.add_node(p_nid,
                node_type="parameter",
                name=param["name"],
                datatype=param.get("datatype", "string"),
                is_param=param.get("is_param", True),
                default_value=param.get("default_value", ""),
            )
        G.add_edge(m_nid, p_nid, edge_type="USES_PARAM")


def _add_session(G: nx.DiGraph, session: dict, folder: str):
    s_nid = nid("session", session["name"])

    # Collect per-instance table prefixes and owner names from session
    table_prefixes: dict[str, str] = {}
    owner_names:    dict[str, str] = {}
    for ti in session.get("transformation_instances", []):
        a = ti.get("attributes", {})
        if "Table Name Prefix" in a:
            table_prefixes[ti["instance_name"]] = a["Table Name Prefix"]
        if "Owner Name" in a:
            owner_names[ti["instance_name"]] = a["Owner Name"]

    # Collect connections and pre/post SQL from SESSIONEXTENSION
    connections = []
    pre_sql_ext = post_sql_ext = None
    for ext in session.get("extensions", []):
        connections.extend(ext.get("connections", []))
        if ext.get("type") == "WRITER":
            ea = ext.get("attributes", {})
            pre_sql_ext  = ea.get("Pre SQL",  "").strip() or None
            post_sql_ext = ea.get("Post SQL", "").strip() or None

    G.add_node(s_nid,
        node_type="session",
        name=session["name"],
        mapping_name=session.get("mapping_name", ""),
        is_valid=session.get("is_valid", True),
        reusable=session.get("reusable", False),
        table_prefixes=table_prefixes,
        owner_names=owner_names,
        connections=connections,
        pre_sql=pre_sql_ext,
        post_sql=post_sql_ext,
        pre_session_command=session.get("pre_session_command"),
        post_success_command=session.get("post_success_command"),
        param_file=session.get("param_file"),
        inline_tasks=session.get("inline_tasks", []),
        valuepairs=session.get("valuepairs", []),
        folder=folder,
    )

    # RUNS edge: session → mapping
    mapping_name = session.get("mapping_name", "")
    if mapping_name:
        m_nid = nid("mapping", mapping_name)
        G.add_edge(s_nid, m_nid, edge_type="RUNS")

    # USES_CONNECTION edges
    for conn in connections:
        var = conn.get("variable", "").strip()
        if var:
            c_nid = nid("connection", var)
            if not G.has_node(c_nid):
                G.add_node(c_nid,
                    node_type="connection",
                    name=var,
                    connection_type=conn.get("type", ""),
                    connection_subtype=conn.get("subtype", ""),
                )
            G.add_edge(s_nid, c_nid, edge_type="USES_CONNECTION")


def _add_task_graph(G: nx.DiGraph, parent_nid: str, container: dict, folder: str):
    """Wire TASKINSTANCE nodes and DEPENDS_ON edges for a workflow or worklet."""
    task_map: dict[str, str] = {}  # task instance name → graph node id

    for ti in container.get("task_instances", []):
        ti_name   = ti["name"]
        task_type = ti["task_type"]

        if task_type == "Session":
            node = nid("session", ti["task_name"])
        elif task_type == "Worklet":
            node = nid("worklet", ti["task_name"])
        elif task_type == "Command":
            node = nid("command", parent_nid, ti_name)
            if not G.has_node(node):
                G.add_node(node,
                    node_type="command",
                    name=ti_name,
                    task_name=ti.get("task_name", ti_name),
                    enabled=ti.get("enabled", True),
                    folder=folder,
                )
        elif task_type == "Start":
            node = nid("start", parent_nid)
            if not G.has_node(node):
                G.add_node(node, node_type="start", name="Start", folder=folder)
        else:
            node = nid("task", parent_nid, ti_name)
            if not G.has_node(node):
                G.add_node(node,
                    node_type="task",
                    name=ti_name,
                    task_type=task_type,
                    enabled=ti.get("enabled", True),
                    folder=folder,
                )

        task_map[ti_name] = node

        if G.has_node(node):
            G.add_edge(node, parent_nid,
                edge_type="PART_OF",
                enabled=ti.get("enabled", True),
                fail_parent_on_fail=ti.get("fail_parent_on_fail", True),
                fail_parent_if_not_run=ti.get("fail_parent_if_not_run", False),
                treat_input_as_and=ti.get("treat_input_as_and", False),
            )

    # DEPENDS_ON edges from WORKFLOWLINK
    for link in container.get("links", []):
        from_node = task_map.get(link["from_task"])
        to_node   = task_map.get(link["to_task"])
        if from_node and to_node:
            G.add_edge(from_node, to_node,
                edge_type="DEPENDS_ON",
                condition=link.get("condition", ""),
                condition_type=link.get("condition_type", "unconditional"),
            )


def _add_worklet(G: nx.DiGraph, worklet: dict, folder: str):
    w_nid = nid("worklet", worklet["name"])
    G.add_node(w_nid,
        node_type="worklet",
        name=worklet["name"],
        description=worklet.get("description", ""),
        folder=folder,
    )
    _add_task_graph(G, w_nid, worklet, folder)


def _add_workflow(G: nx.DiGraph, wf: dict, folder: str, source_file: str):
    w_nid = nid("workflow", wf["name"])
    G.add_node(w_nid,
        node_type="workflow",
        name=wf["name"],
        server=wf.get("server", ""),
        domain=wf.get("domain", ""),
        enabled=wf.get("enabled", True),
        suspend_on_error=wf.get("suspend_on_error", True),
        schedule_type=wf.get("schedule_type", "ONDEMAND"),
        source_file=source_file,
        folder=folder,
    )
    _add_task_graph(G, w_nid, wf, folder)


# ─── top-level builder ───────────────────────────────────────────────────────

def build_graph(parsed_dir: Path) -> nx.DiGraph:
    """Build a NetworkX DiGraph from all parsed JSON files in parsed_dir."""
    G = nx.DiGraph()

    for json_file in sorted(parsed_dir.glob("*.json")):
        with open(json_file, encoding="utf-8") as f:
            data = json.load(f)

        folder      = data["folder"]["name"]
        source_file = data["source_file"]

        for src in data.get("sources", []):
            _add_source(G, src, folder)

        for tgt in data.get("targets", []):
            _add_target(G, tgt, folder)

        for t in data.get("reusable_transformations", []):
            t_nid = nid("transform_reusable", t["name"])
            props = _transform_props(t)
            props["reusable"] = True
            G.add_node(t_nid,
                node_type="transformation",
                name=t["name"],
                mapping_name=None,
                folder=folder,
                **props,
            )

        for sc in data.get("shortcuts", []):
            sc_nid = nid("shortcut", sc["name"])
            G.add_node(sc_nid,
                node_type="shortcut",
                name=sc["name"],
                folder_name=sc.get("folder_name", ""),
                object_name=sc.get("object_name", ""),
                object_type=sc.get("object_type", ""),
                folder=folder,
            )

        for mapping in data.get("mappings", []):
            _add_mapping(G, mapping, folder)

        for session in data.get("sessions", []):
            _add_session(G, session, folder)

        for worklet in data.get("worklets", []):
            _add_worklet(G, worklet, folder)

        wf = data.get("workflow")
        if wf:
            _add_workflow(G, wf, folder, source_file)

    return G


# ─── utility queries ─────────────────────────────────────────────────────────

def list_workflows(G: nx.DiGraph) -> list[dict]:
    return [
        {"name": d["name"], "folder": d.get("folder", ""), "source_file": d.get("source_file", "")}
        for _, d in G.nodes(data=True)
        if d.get("node_type") == "workflow"
    ]


def list_workflow_names(G: nx.DiGraph) -> list[str]:
    return [d["name"] for _, d in G.nodes(data=True) if d.get("node_type") == "workflow"]


if __name__ == "__main__":
    parsed_dir = Path(__file__).parent / "parsed_workflows"
    G = build_graph(parsed_dir)
    print(f"Graph built: {G.number_of_nodes()} nodes, {G.number_of_edges()} edges")

    by_type: dict[str, int] = {}
    for _, d in G.nodes(data=True):
        t = d.get("node_type", "unknown")
        by_type[t] = by_type.get(t, 0) + 1
    for t, c in sorted(by_type.items()):
        print(f"  {t}: {c}")

    print("\nWorkflows:")
    for wf in list_workflows(G):
        print(f"  {wf['name']} ({wf['folder']})")
