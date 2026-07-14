#!/usr/bin/env python3
"""
Informatica XML Parser — Phase 1
Parses Informatica PowerMart XML workflow files into structured JSON
for knowledge graph construction.

Handles:
- Windows-1252 encoding
- DTD declarations without the .dtd file
- XML entity escaping (&apos; &gt; &amp; &#xD;&#xA;)
- All transformation types found in these workflows
- Router groups and REF_FIELD port references
- Reusable/shortcut transformations (cross-folder Sequence refs)
- Session pre/post SQL, commands, connection references
- Workflow/Worklet link conditions classified by type
"""

import json
import sys
from pathlib import Path

try:
    from lxml import etree
except ImportError:
    sys.exit("lxml is required: pip install lxml")


# ─── attribute helpers ───────────────────────────────────────────────────────

def attr(el, name: str, default: str = "") -> str:
    return (el.get(name) or default).strip()


def table_attrs(el) -> dict:
    """TABLEATTRIBUTE children → {name: value}"""
    return {attr(ta, "NAME"): attr(ta, "VALUE") for ta in el.findall("TABLEATTRIBUTE")}


def element_attrs(el) -> dict:
    """ATTRIBUTE children → {name: value}"""
    return {a.get("NAME", "").strip(): a.get("VALUE", "").strip() for a in el.findall("ATTRIBUTE")}


# ─── source / target ─────────────────────────────────────────────────────────

def parse_source(el) -> dict:
    return {
        "name": attr(el, "NAME"),
        "db_type": attr(el, "DATABASETYPE"),
        "db_name": attr(el, "DBDNAME"),
        "owner": attr(el, "OWNERNAME"),
        "description": attr(el, "DESCRIPTION"),
        "fields": [
            {
                "name": attr(f, "NAME"),
                "datatype": attr(f, "DATATYPE"),
                "keytype": attr(f, "KEYTYPE"),
                "precision": int(attr(f, "PRECISION") or 0),
                "scale": int(attr(f, "SCALE") or 0),
                "nullable": attr(f, "NULLABLE"),
                "field_number": int(attr(f, "FIELDNUMBER") or 0),
            }
            for f in el.findall("SOURCEFIELD")
        ],
    }


def parse_target(el) -> dict:
    return {
        "name": attr(el, "NAME"),
        "db_type": attr(el, "DATABASETYPE"),
        "constraint": attr(el, "CONSTRAINT"),
        "description": attr(el, "DESCRIPTION"),
        "fields": [
            {
                "name": attr(f, "NAME"),
                "datatype": attr(f, "DATATYPE"),
                "keytype": attr(f, "KEYTYPE"),
                "precision": int(attr(f, "PRECISION") or 0),
                "scale": int(attr(f, "SCALE") or 0),
                "nullable": attr(f, "NULLABLE"),
                "field_number": int(attr(f, "FIELDNUMBER") or 0),
            }
            for f in el.findall("TARGETFIELD")
        ],
    }


# ─── transformation ──────────────────────────────────────────────────────────

def parse_transformation(el) -> dict:
    # Router groups (INPUT / OUTPUT / OUTPUT/DEFAULT)
    groups = [
        {
            "name": attr(g, "NAME"),
            "type": attr(g, "TYPE"),
            "expression": attr(g, "EXPRESSION"),
            "order": int(attr(g, "ORDER") or 0),
        }
        for g in el.findall("GROUP")
    ]

    fields = [
        {
            "name": attr(f, "NAME"),
            "datatype": attr(f, "DATATYPE"),
            "expression": attr(f, "EXPRESSION"),
            "expression_type": attr(f, "EXPRESSIONTYPE"),
            "port_type": attr(f, "PORTTYPE"),
            "precision": int(attr(f, "PRECISION") or 0),
            "scale": int(attr(f, "SCALE") or 0),
            "default_value": attr(f, "DEFAULTVALUE"),
            "group": attr(f, "GROUP"),          # Router: which group this port belongs to
            "ref_field": attr(f, "REF_FIELD"),  # Router: which INPUT field this output mirrors
        }
        for f in el.findall("TRANSFORMFIELD")
    ]

    ta = table_attrs(el)

    return {
        "name": attr(el, "NAME"),
        "type": attr(el, "TYPE"),
        "reusable": attr(el, "REUSABLE") == "YES",
        "description": attr(el, "DESCRIPTION"),
        "fields": fields,
        "groups": groups,
        "table_attributes": ta,
        # Convenience extractions so the KG builder doesn't have to dig into table_attributes
        "sql_override":         ta.get("Sql Query", "").strip() or None,
        "source_filter":        ta.get("Source Filter", "").strip() or None,
        "user_defined_join":    ta.get("User Defined Join", "").strip() or None,
        "pre_sql":              ta.get("Pre SQL", "").strip() or None,
        "post_sql":             ta.get("Post SQL", "").strip() or None,
        "select_distinct":      ta.get("Select Distinct", "NO") == "YES",
        "lookup_table":         ta.get("Lookup table name", "").strip() or None,
        "lookup_condition":     ta.get("Lookup condition", "").strip() or None,
        "lookup_sql_override":  ta.get("Lookup Sql Override", "").strip() or None,
        "lookup_caching":       ta.get("Lookup caching enabled", "NO") == "YES",
        "lookup_connection":    ta.get("Connection Information", "").strip() or None,
        "filter_condition":     ta.get("Filter Condition", "").strip() or None,
        "update_strategy_expr": ta.get("Update Strategy Expression", "").strip() or None,
        "pushdown_opt":         ta.get("Pushdown Optimization", "").strip() or None,
    }


# ─── mapping ─────────────────────────────────────────────────────────────────

def parse_instance(el) -> dict:
    return {
        "name": attr(el, "NAME"),
        "transformation_name": attr(el, "TRANSFORMATION_NAME"),
        "transformation_type": attr(el, "TRANSFORMATION_TYPE"),
        "type": attr(el, "TYPE"),
        "db_name": attr(el, "DBDNAME"),
        "reusable": attr(el, "REUSABLE") == "YES",
        "associated_sources": [attr(a, "NAME") for a in el.findall("ASSOCIATED_SOURCE_INSTANCE")],
    }


def parse_connector(el) -> dict:
    return {
        "from_field":         attr(el, "FROMFIELD"),
        "from_instance":      attr(el, "FROMINSTANCE"),
        "from_instance_type": attr(el, "FROMINSTANCETYPE"),
        "to_field":           attr(el, "TOFIELD"),
        "to_instance":        attr(el, "TOINSTANCE"),
        "to_instance_type":   attr(el, "TOINSTANCETYPE"),
    }


def parse_mapping(el) -> dict:
    return {
        "name":        attr(el, "NAME"),
        "description": attr(el, "DESCRIPTION"),
        "is_valid":    attr(el, "ISVALID") == "YES",
        "parameters": [
            {
                "name":          attr(v, "NAME"),
                "datatype":      attr(v, "DATATYPE"),
                "is_param":      attr(v, "ISPARAM") == "YES",
                "default_value": attr(v, "DEFAULTVALUE"),
                "precision":     int(attr(v, "PRECISION") or 0),
            }
            for v in el.findall("MAPPINGVARIABLE")
        ],
        "transformations": [parse_transformation(t) for t in el.findall("TRANSFORMATION")],
        "instances":        [parse_instance(i)      for i in el.findall("INSTANCE")],
        "connectors":       [parse_connector(c)     for c in el.findall("CONNECTOR")],
        "target_load_order": [
            {"order": int(attr(t, "ORDER") or 0), "target_instance": attr(t, "TARGETINSTANCE")}
            for t in el.findall("TARGETLOADORDER")
        ],
    }


# ─── session ─────────────────────────────────────────────────────────────────

def parse_sesstransformationinst(el) -> dict:
    partitions = [
        {"type": attr(p, "PARTITIONTYPE"), "attributes": element_attrs(p)}
        for p in el.findall("PARTITION")
    ]
    return {
        "instance_name":       attr(el, "SINSTANCENAME"),
        "transformation_name": attr(el, "TRANSFORMATIONNAME"),
        "transformation_type": attr(el, "TRANSFORMATIONTYPE"),
        "pipeline":            int(attr(el, "PIPELINE") or 0),
        "stage":               int(attr(el, "STAGE") or 0),
        "partition_type":      attr(el, "PARTITIONTYPE"),
        "is_repartition":      attr(el, "ISREPARTITIONPOINT") == "YES",
        "attributes":          element_attrs(el),
        "partitions":          partitions,
    }


def parse_session_extension(el) -> dict:
    connections = [
        {
            "name":    attr(c, "CONNECTIONNAME"),
            "type":    attr(c, "CONNECTIONTYPE"),
            "subtype": attr(c, "CONNECTIONSUBTYPE"),
            "variable": attr(c, "VARIABLE"),
        }
        for c in el.findall("CONNECTIONREFERENCE")
    ]
    return {
        "name":        attr(el, "NAME"),
        "type":        attr(el, "TYPE"),
        "connections": connections,
        "attributes":  element_attrs(el),
    }


def parse_session(el) -> dict:
    top_attrs = element_attrs(el)
    valuepairs = [
        {"parameter": attr(v, "PARAM"), "value": attr(v, "VALUE")}
        for v in el.findall("VALUEPAIR")
    ]
    # Also find TASK children inside SESSION (pre/post command tasks in ALV_700 pattern)
    inline_tasks = [
        {
            "name": attr(t, "NAME"),
            "type": attr(t, "TYPE"),
            "attributes": element_attrs(t),
            "valuepairs": [
                {"parameter": attr(v, "PARAM"), "value": attr(v, "VALUE")}
                for v in t.findall("VALUEPAIR")
            ],
        }
        for t in el.findall("TASK")
    ]

    return {
        "name":         attr(el, "NAME"),
        "mapping_name": attr(el, "MAPPINGNAME"),
        "is_valid":     attr(el, "ISVALID") == "YES",
        "reusable":     attr(el, "REUSABLE") == "YES",
        "transformation_instances": [
            parse_sesstransformationinst(s) for s in el.findall("SESSTRANSFORMATIONINST")
        ],
        "extensions":    [parse_session_extension(e) for e in el.findall("SESSIONEXTENSION")],
        "inline_tasks":  inline_tasks,
        "valuepairs":    valuepairs,
        "attributes":    top_attrs,
        # Pull out common session-level attributes for convenience
        "pre_session_command":    top_attrs.get("Pre-session command task", "").strip() or None,
        "post_success_command":   top_attrs.get("Post-session success command task", "").strip() or None,
        "param_file":             top_attrs.get("Parameter Filename", "").strip() or None,
    }


# ─── workflow / worklet ───────────────────────────────────────────────────────

def _classify_condition(condition: str) -> str:
    """Classify WORKFLOWLINK condition for Airflow TriggerRule mapping."""
    c = condition.strip().upper()
    if not c:
        return "unconditional"
    if "SUCCEEDED" in c and ("OR" in c or "DISABLED" in c):
        return "success_or_disabled"   # → TriggerRule.ALL_DONE
    if "SUCCEEDED" in c:
        return "success_only"          # → default Airflow dependency
    if "FAILED" in c:
        return "on_failure"
    return "custom"


def parse_workflow_link(el) -> dict:
    condition = attr(el, "CONDITION")
    return {
        "from_task":      attr(el, "FROMTASK"),
        "to_task":        attr(el, "TOTASK"),
        "condition":      condition,
        "condition_type": _classify_condition(condition),
    }


def parse_task_instance(el) -> dict:
    session_exts = [parse_session_extension(e) for e in el.findall("SESSIONEXTENSION")]
    return {
        "name":                 attr(el, "NAME"),
        "task_name":            attr(el, "TASKNAME"),
        "task_type":            attr(el, "TASKTYPE"),
        "enabled":              attr(el, "ISENABLED") != "NO",
        "reusable":             attr(el, "REUSABLE") == "YES",
        "fail_parent_on_fail":  attr(el, "FAIL_PARENT_IF_INSTANCE_FAILS") != "NO",
        "fail_parent_if_not_run": attr(el, "FAIL_PARENT_IF_INSTANCE_DID_NOT_RUN") == "YES",
        "treat_input_as_and":   attr(el, "TREAT_INPUTLINK_AS_AND") == "YES",
        "session_extensions":   session_exts,
    }


def parse_inline_task(el) -> dict:
    """TASK element defined inside WORKFLOW/WORKLET (Command, Email, Start)."""
    return {
        "name":       attr(el, "NAME"),
        "type":       attr(el, "TYPE"),
        "reusable":   attr(el, "REUSABLE") == "YES",
        "description": attr(el, "DESCRIPTION"),
        "attributes": element_attrs(el),
        "valuepairs": [
            {"parameter": attr(v, "PARAM"), "value": attr(v, "VALUE")}
            for v in el.findall("VALUEPAIR")
        ],
    }


def parse_workflow_or_worklet(el) -> dict:
    scheduler = el.find("SCHEDULER")
    schedule_type = "ONDEMAND"
    if scheduler is not None:
        si = scheduler.find("SCHEDULEINFO")
        if si is not None:
            schedule_type = attr(si, "SCHEDULETYPE", "ONDEMAND")

    return {
        "name":              attr(el, "NAME"),
        "description":       attr(el, "DESCRIPTION"),
        "server":            attr(el, "SERVERNAME"),
        "domain":            attr(el, "SERVER_DOMAINNAME"),
        "enabled":           attr(el, "ISENABLED") != "NO",
        "suspend_on_error":  attr(el, "SUSPEND_ON_ERROR") == "YES",
        "schedule_type":     schedule_type,
        "task_instances":    [parse_task_instance(ti) for ti in el.findall("TASKINSTANCE")],
        "links":             [parse_workflow_link(lnk) for lnk in el.findall("WORKFLOWLINK")],
        "inline_tasks":      [parse_inline_task(t)    for t  in el.findall("TASK")],
        "variables": [
            {
                "name":          attr(v, "NAME"),
                "datatype":      attr(v, "DATATYPE"),
                "is_param":      attr(v, "ISPARAM") == "YES",
                "default_value": attr(v, "DEFAULTVALUE"),
            }
            for v in el.findall("WORKFLOWVARIABLE")
        ],
        "attributes": element_attrs(el),
    }


# ─── shortcut ────────────────────────────────────────────────────────────────

def parse_shortcut(el) -> dict:
    return {
        "name":        attr(el, "NAME"),
        "folder_name": attr(el, "FOLDERNAME"),
        "object_name": attr(el, "OBJECTNAME"),
        "object_type": attr(el, "OBJECTTYPE"),
        "reusable":    attr(el, "REUSABLE") == "YES",
    }


# ─── top-level file parser ───────────────────────────────────────────────────

def parse_file(filepath: Path) -> dict:
    """Parse one Informatica XML file → structured dict."""
    # load_dtd=False: skip powrmart.dtd lookup
    # resolve_entities=False: don't try to expand DTD entities
    # recover=True: tolerate minor malformedness
    # lxml still unescapes standard XML entities (&apos; &gt; &amp; &#xD;&#xA;) automatically
    parser = etree.XMLParser(
        load_dtd=False,
        no_network=True,
        resolve_entities=False,
        recover=True,
        encoding="windows-1252",
    )
    tree = etree.parse(str(filepath), parser)
    root = tree.getroot()

    repo   = root.find("REPOSITORY")
    folder = repo.find("FOLDER")

    # Folder-level REUSABLE transformations (Sequence generators shared across mappings)
    reusable_transforms = [
        parse_transformation(t)
        for t in folder.findall("TRANSFORMATION")
        if attr(t, "REUSABLE") == "YES"
    ]

    workflow_el = folder.find("WORKFLOW")

    return {
        "source_file": filepath.name,
        "repository":  attr(repo,   "NAME"),
        "folder": {
            "name":        attr(folder, "NAME"),
            "owner":       attr(folder, "OWNER"),
            "description": attr(folder, "DESCRIPTION"),
            "uuid":        attr(folder, "UUID"),
        },
        "sources":                  [parse_source(s)               for s in folder.findall("SOURCE")],
        "targets":                  [parse_target(t)               for t in folder.findall("TARGET")],
        "reusable_transformations": reusable_transforms,
        "shortcuts":                [parse_shortcut(s)             for s in folder.findall("SHORTCUT")],
        "mappings":                 [parse_mapping(m)              for m in folder.findall("MAPPING")],
        "sessions":                 [parse_session(s)              for s in folder.findall("SESSION")],
        "worklets":                 [parse_workflow_or_worklet(w)  for w in folder.findall("WORKLET")],
        "workflow": parse_workflow_or_worklet(workflow_el) if workflow_el is not None else None,
    }


# ─── summary helpers ─────────────────────────────────────────────────────────

def _transform_types(result: dict) -> dict:
    """Count transformation types across all mappings in a parsed result."""
    counts = {}
    for mapping in result["mappings"]:
        for t in mapping["transformations"]:
            counts[t["type"]] = counts.get(t["type"], 0) + 1
    for t in result["reusable_transformations"]:
        counts[t["type"]] = counts.get(t["type"], 0) + 1
    return counts


def _execution_chain(result: dict) -> list:
    """Return the top-level task execution order from workflow links."""
    wf = result.get("workflow")
    if not wf:
        return []
    links = wf["links"]
    chain = []
    # Build simple ordered chain starting from Start
    order = {"Start": 0}
    for lnk in links:
        if lnk["from_task"] not in order:
            order[lnk["from_task"]] = len(order)
        order[lnk["to_task"]] = max(order.get(lnk["to_task"], 0), order[lnk["from_task"]] + 1)
    return [k for k, _ in sorted(order.items(), key=lambda x: x[1])]


def print_summary(result: dict):
    wf = result.get("workflow", {}) or {}
    print(f"\n  Folder:    {result['folder']['name']}")
    print(f"  Sources:   {len(result['sources'])} | Targets: {len(result['targets'])}")
    print(f"  Mappings:  {len(result['mappings'])} | Sessions: {len(result['sessions'])}")
    print(f"  Worklets:  {len(result['worklets'])} | Workflow tasks: {len(wf.get('task_instances', []))}")
    types = _transform_types(result)
    if types:
        type_str = ", ".join(f"{k}={v}" for k, v in sorted(types.items()))
        print(f"  Transform types: {type_str}")
    if result["reusable_transformations"]:
        names = [t["name"] for t in result["reusable_transformations"]]
        print(f"  Reusable transforms: {names}")
    if result["shortcuts"]:
        sc = [f"{s['name']} (from {s['folder_name']})" for s in result["shortcuts"]]
        print(f"  Shortcuts: {sc}")
    chain = _execution_chain(result)
    if chain:
        print(f"  Exec chain: {' -> '.join(chain)}")
    # Flag any parameterized SQL
    for m in result["mappings"]:
        for t in m["transformations"]:
            if t.get("sql_override") and "$$" in (t["sql_override"] or ""):
                print(f"  [!] Parameterized SQL in {m['name']} / {t['name']}")
            if t.get("sql_override") and len(t["sql_override"]) > 50:
                snippet = t["sql_override"][:80].replace("\n", " ")
                print(f"  SQL override in {t['name']}: {snippet}...")


# ─── main ────────────────────────────────────────────────────────────────────

def main():
    xml_dir    = Path(__file__).parent
    output_dir = xml_dir / "parsed_workflows"
    output_dir.mkdir(exist_ok=True)

    xml_files = sorted(p for p in xml_dir.glob("*.xml"))
    if not xml_files:
        print("No XML files found in", xml_dir)
        return

    print(f"Parsing {len(xml_files)} XML files -> {output_dir}\n{'-' * 60}")
    ok, errors = 0, []

    for xml_file in xml_files:
        print(f"\n[+] {xml_file.name}")
        try:
            result   = parse_file(xml_file)
            out_path = output_dir / (xml_file.stem + ".json")
            with open(out_path, "w", encoding="utf-8") as f:
                json.dump(result, f, indent=2, ensure_ascii=False)
            print_summary(result)
            print(f"  -> {out_path.name}")
            ok += 1
        except Exception as e:
            errors.append((xml_file.name, e))
            print(f"  ERROR: {e}")

    print(f"\n{'-' * 60}")
    print(f"Done: {ok}/{len(xml_files)} parsed successfully.")
    if errors:
        print("Failures:")
        for name, err in errors:
            print(f"  {name}: {err}")


if __name__ == "__main__":
    main()
