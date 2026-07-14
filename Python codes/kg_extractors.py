"""
KG Extractors
Pull the right subgraph slice from the KG for each of the 3 LLM prompts.

  extract_mapping_subgraph(G, mapping_name)   → input for SQL prompt
  extract_parameter_subgraph(G, workflow_name) → input for YAML prompt
  extract_workflow_subgraph(G, workflow_name)  → input for DAG prompt
  get_sessions_for_workflow(G, workflow_name)  → helper used by converter
"""

import networkx as nx
from kg_builder import nid


# ─── helpers ─────────────────────────────────────────────────────────────────

def _node(G: nx.DiGraph, node_id: str) -> dict:
    return G.nodes[node_id] if G.has_node(node_id) else {}


def _edges_of_type(G: nx.DiGraph, edge_type: str):
    return [(u, v, d) for u, v, d in G.edges(data=True) if d.get("edge_type") == edge_type]


def _successors_of_type(G: nx.DiGraph, node_id: str, edge_type: str, node_type: str | None = None):
    return [
        v for u, v, d in G.out_edges(node_id, data=True)
        if d.get("edge_type") == edge_type
        and (node_type is None or _node(G, v).get("node_type") == node_type)
    ]


def _predecessors_of_type(G: nx.DiGraph, node_id: str, edge_type: str, node_type: str | None = None):
    return [
        u for u, v, d in G.in_edges(node_id, data=True)
        if d.get("edge_type") == edge_type
        and (node_type is None or _node(G, u).get("node_type") == node_type)
    ]


# ─── mapping subgraph (for SQL prompt) ───────────────────────────────────────

def extract_mapping_subgraph(G: nx.DiGraph, mapping_name: str) -> dict | None:
    m_nid = nid("mapping", mapping_name)
    if not G.has_node(m_nid):
        return None

    mapping_data = _node(G, m_nid)

    # Collect all FLOWS_TO edges that belong to this mapping
    mapping_flows = [
        (u, v, d) for u, v, d in G.edges(data=True)
        if d.get("edge_type") == "FLOWS_TO" and d.get("mapping_name") == mapping_name
    ]

    # Build a mini-graph for topological ordering of the pipeline
    mini = nx.DiGraph()
    all_flow_nodes = set()
    for u, v, _ in mapping_flows:
        mini.add_edge(u, v)
        all_flow_nodes.add(u)
        all_flow_nodes.add(v)

    try:
        ordered_nodes = list(nx.topological_sort(mini))
    except nx.NetworkXUnfeasible:
        ordered_nodes = list(all_flow_nodes)

    sources  = []
    targets  = []
    pipeline = []

    for node_id in ordered_nodes:
        nd = _node(G, node_id)
        if not nd:
            continue
        nt = nd.get("node_type", "")

        if nt == "source":
            sources.append({
                "name":    nd["name"],
                "db_type": nd.get("db_type", ""),
                "db_name": nd.get("db_name", ""),
                "owner":   nd.get("owner", ""),
                "fields":  nd.get("fields", []),
            })
        elif nt == "target":
            targets.append({
                "name":    nd["name"],
                "db_type": nd.get("db_type", ""),
                "fields":  nd.get("fields", []),
            })
        elif nt == "transformation":
            pipeline.append({
                "name":               nd["name"],
                "type":               nd.get("transform_type", ""),
                "fields":             nd.get("fields", []),
                "groups":             nd.get("groups", []),
                "sql_override":       nd.get("sql_override"),
                "source_filter":      nd.get("source_filter"),
                "user_defined_join":  nd.get("user_defined_join"),
                "pre_sql":            nd.get("pre_sql"),
                "post_sql":           nd.get("post_sql"),
                "select_distinct":    nd.get("select_distinct", False),
                "lookup_table":       nd.get("lookup_table"),
                "lookup_condition":   nd.get("lookup_condition"),
                "lookup_caching":     nd.get("lookup_caching", False),
                "lookup_connection":  nd.get("lookup_connection"),
                "filter_condition":   nd.get("filter_condition"),
                "update_strategy_expr": nd.get("update_strategy_expr"),
            })

    # Field-level lineage
    field_lineage = [
        {
            "from_field":    d["from_field"],
            "from_instance": d.get("from_instance", ""),
            "from_type":     d.get("from_instance_type", ""),
            "to_field":      d["to_field"],
            "to_instance":   d.get("to_instance", ""),
            "to_type":       d.get("to_instance_type", ""),
        }
        for _, _, d in mapping_flows
    ]

    return {
        "mapping_name":  mapping_name,
        "description":   mapping_data.get("description", ""),
        "sources":       sources,
        "targets":       targets,
        "pipeline":      pipeline,
        "field_lineage": field_lineage,
        "parameters":    mapping_data.get("parameters", []),
    }


# ─── parameter subgraph (for YAML prompt) ────────────────────────────────────

def extract_parameter_subgraph(G: nx.DiGraph, workflow_name: str) -> dict:
    wf_nid = nid("workflow", workflow_name)
    wf_data = _node(G, wf_nid)

    sessions  = get_sessions_for_workflow(G, workflow_name)
    all_mappings = _get_all_mappings_for_workflow(G, workflow_name)

    # Parameters: from all mappings
    params_seen: dict[str, dict] = {}
    for m in all_mappings:
        m_nid = nid("mapping", m["mapping_name"])
        for p_nid in _successors_of_type(G, m_nid, "USES_PARAM", "parameter"):
            pd = _node(G, p_nid)
            name = pd.get("name", "")
            if name and name not in params_seen:
                params_seen[name] = {
                    "name":          name,
                    "datatype":      pd.get("datatype", "string"),
                    "default_value": pd.get("default_value", ""),
                    "used_in":       [],
                }
            if name:
                params_seen[name]["used_in"].append(m["mapping_name"])

    # Connections: from all sessions
    connections_seen: dict[str, dict] = {}
    for s in sessions:
        s_nid = nid("session", s["name"])
        for c_nid in _successors_of_type(G, s_nid, "USES_CONNECTION", "connection"):
            cd = _node(G, c_nid)
            var = cd.get("name", "")
            if var and var not in connections_seen:
                connections_seen[var] = {
                    "variable":          var,
                    "connection_type":   cd.get("connection_type", ""),
                    "connection_subtype": cd.get("connection_subtype", ""),
                    "used_in_sessions":  [],
                }
            if var:
                connections_seen[var]["used_in_sessions"].append(s["name"])

    # Source tables
    source_tables = []
    seen_src = set()
    for m in all_mappings:
        m_nid = nid("mapping", m["mapping_name"])
        for flow_u, _, fd in G.edges(m_nid, data=True):
            pass
        # Get source nodes connected via FLOWS_TO in this mapping
        for u, v, d in G.edges(data=True):
            if d.get("edge_type") == "FLOWS_TO" and d.get("mapping_name") == m["mapping_name"]:
                src_d = _node(G, u)
                if src_d.get("node_type") == "source" and src_d.get("name") not in seen_src:
                    seen_src.add(src_d["name"])
                    source_tables.append({
                        "name":    src_d["name"],
                        "db_type": src_d.get("db_type", ""),
                        "owner":   src_d.get("owner", ""),
                        "db_name": src_d.get("db_name", ""),
                    })

    # Target tables
    target_tables = []
    seen_tgt = set()
    for m in all_mappings:
        for _, v, d in G.edges(data=True):
            if d.get("edge_type") == "FLOWS_TO" and d.get("mapping_name") == m["mapping_name"]:
                tgt_d = _node(G, v)
                if tgt_d.get("node_type") == "target" and tgt_d.get("name") not in seen_tgt:
                    seen_tgt.add(tgt_d["name"])
                    target_tables.append({
                        "name":    tgt_d["name"],
                        "db_type": tgt_d.get("db_type", ""),
                    })

    return {
        "workflow_name": workflow_name,
        "folder":        wf_data.get("folder", ""),
        "parameters":    list(params_seen.values()),
        "connections":   list(connections_seen.values()),
        "source_tables": source_tables,
        "target_tables": target_tables,
        "mappings":      [m["mapping_name"] for m in all_mappings],
        "sessions":      [s["name"] for s in sessions],
    }


# ─── workflow subgraph (for DAG prompt) ──────────────────────────────────────

def extract_workflow_subgraph(G: nx.DiGraph, workflow_name: str) -> dict:
    wf_nid  = nid("workflow", workflow_name)
    wf_data = _node(G, wf_nid)

    task_instances = _extract_task_instances(G, wf_nid)
    links          = _extract_links(G, wf_nid)
    worklets       = _extract_worklets(G, wf_nid)
    sessions       = get_sessions_for_workflow(G, workflow_name)

    # Tag sessions that have pre/post SQL
    pre_post_tasks = []
    for s in sessions:
        s_data = _node(G, nid("session", s["name"]))
        if s_data.get("pre_sql") or s_data.get("post_sql") or \
           s_data.get("pre_session_command") or s_data.get("post_success_command"):
            pre_post_tasks.append({
                "session_name":        s["name"],
                "pre_sql":             s_data.get("pre_sql"),
                "post_sql":            s_data.get("post_sql"),
                "pre_session_command": s_data.get("pre_session_command"),
                "post_success_command": s_data.get("post_success_command"),
                "valuepairs":          s_data.get("valuepairs", []),
            })

    return {
        "workflow_name":    workflow_name,
        "folder":           wf_data.get("folder", ""),
        "server":           wf_data.get("server", ""),
        "schedule_type":    wf_data.get("schedule_type", "ONDEMAND"),
        "suspend_on_error": wf_data.get("suspend_on_error", True),
        "task_instances":   task_instances,
        "links":            links,
        "worklets":         worklets,
        "sessions":         sessions,
        "pre_post_tasks":   pre_post_tasks,
    }


def _extract_task_instances(G: nx.DiGraph, parent_nid: str) -> list[dict]:
    tasks = []
    for task_nid, _, part_d in G.in_edges(parent_nid, data=True):
        if part_d.get("edge_type") != "PART_OF":
            continue
        td = _node(G, task_nid)
        nt = td.get("node_type", "")

        entry = {
            "name":                task_nid.split("::")[-1],
            "node_id":             task_nid,
            "task_type":           nt,
            "enabled":             part_d.get("enabled", True),
            "fail_parent_on_fail": part_d.get("fail_parent_on_fail", True),
            "fail_parent_if_not_run": part_d.get("fail_parent_if_not_run", False),
            "treat_input_as_and":  part_d.get("treat_input_as_and", False),
        }

        if nt == "session":
            entry["mapping_name"] = td.get("mapping_name", "")
            entry["pre_sql"]      = td.get("pre_sql")
            entry["post_sql"]     = td.get("post_sql")
        elif nt == "command":
            entry["valuepairs"]   = td.get("valuepairs", [])
        elif nt == "worklet":
            entry["description"]  = td.get("description", "")

        tasks.append(entry)
    return tasks


def _extract_links(G: nx.DiGraph, parent_nid: str) -> list[dict]:
    # Get all task nodes that are PART_OF this parent
    member_nids = {u for u, v, d in G.in_edges(parent_nid, data=True) if d.get("edge_type") == "PART_OF"}

    links = []
    for u, v, d in G.edges(data=True):
        if d.get("edge_type") == "DEPENDS_ON" and u in member_nids and v in member_nids:
            links.append({
                "from_task":      u.split("::")[-1],
                "from_node_id":   u,
                "to_task":        v.split("::")[-1],
                "to_node_id":     v,
                "condition":      d.get("condition", ""),
                "condition_type": d.get("condition_type", "unconditional"),
            })
    return links


def _extract_worklets(G: nx.DiGraph, workflow_nid: str) -> list[dict]:
    worklets = []
    for wlt_nid, _, d in G.in_edges(workflow_nid, data=True):
        if d.get("edge_type") != "PART_OF":
            continue
        wd = _node(G, wlt_nid)
        if wd.get("node_type") != "worklet":
            continue
        worklets.append({
            "name":           wd["name"],
            "description":    wd.get("description", ""),
            "task_instances": _extract_task_instances(G, wlt_nid),
            "links":          _extract_links(G, wlt_nid),
        })
    return worklets


# ─── helper: get sessions for a workflow (incl. inside worklets) ─────────────

def get_sessions_for_workflow(G: nx.DiGraph, workflow_name: str) -> list[dict]:
    wf_nid = nid("workflow", workflow_name)
    sessions = []

    def _collect(parent_nid: str, depth: int = 0):
        for task_nid, _, d in G.in_edges(parent_nid, data=True):
            if d.get("edge_type") != "PART_OF":
                continue
            td = _node(G, task_nid)
            nt = td.get("node_type", "")
            if nt == "session":
                sessions.append({
                    "name":         td["name"],
                    "mapping_name": td.get("mapping_name", ""),
                    "pre_sql":      td.get("pre_sql"),
                    "post_sql":     td.get("post_sql"),
                    "connections":  td.get("connections", []),
                    "param_file":   td.get("param_file"),
                })
            elif nt == "worklet" and depth < 3:
                _collect(task_nid, depth + 1)

    _collect(wf_nid)
    return sessions


def _get_all_mappings_for_workflow(G: nx.DiGraph, workflow_name: str) -> list[dict]:
    sessions = get_sessions_for_workflow(G, workflow_name)
    mappings = []
    seen = set()
    for s in sessions:
        mn = s.get("mapping_name", "")
        if mn and mn not in seen:
            seen.add(mn)
            mappings.append({"mapping_name": mn, "session_name": s["name"]})
    return mappings
