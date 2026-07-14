#!/usr/bin/env python3
"""
Converter — main orchestration script.
Builds the Knowledge Graph, extracts subgraphs, and calls the Claude API
with the 3 prompts to generate BQ SQL, YAML config, and Airflow DAG.

Usage:
  # Convert one workflow (needs API key)
  python converter.py --workflow Wkfl_SSP_FINC_LOB_DIM --api-key sk-ant-...

  # Dry-run: save ready-to-paste prompt files, no API key needed
  python converter.py --workflow Wkfl_SSP_FINC_LOB_DIM --dry-run

  # Convert all workflows
  python converter.py --all --api-key sk-ant-...

  # List available workflows
  python converter.py --list
"""

import argparse
import json
import os
import sys
import time
from pathlib import Path

try:
    import anthropic
except ImportError:
    anthropic = None  # only needed when not in dry-run mode

from kg_builder    import build_graph, list_workflow_names
from kg_extractors import (
    extract_mapping_subgraph,
    extract_parameter_subgraph,
    extract_workflow_subgraph,
    get_sessions_for_workflow,
)
from context_layer import get_sql_context, get_yaml_context, get_dag_context
from prompts       import SQL_SYSTEM_PROMPT, YAML_SYSTEM_PROMPT, DAG_SYSTEM_PROMPT

DIVIDER = "=" * 70


# ─── dry-run file builder ─────────────────────────────────────────────────────

def build_prompt_file(label: str, system_prompt: str, user_msg: str) -> str:
    """
    Assemble a single copy-pasteable text block containing both
    the system prompt and the user message (KG subgraph + context layer).
    Paste the entire contents of one of these files into Claude.ai.
    """
    return "\n".join([
        DIVIDER,
        f"PROMPT TYPE : {label}",
        f"HOW TO USE  : Copy everything below this header into Claude.ai",
        f"              (or send via API as system= + user= fields shown below)",
        DIVIDER,
        "",
        ">>> SYSTEM PROMPT (paste into the System field, or send as system= in API) <<<",
        "",
        system_prompt,
        "",
        DIVIDER,
        "",
        ">>> USER MESSAGE (paste into the chat / send as the user message in API) <<<",
        "",
        user_msg,
        "",
        DIVIDER,
    ])


def dry_run_workflow(workflow_name: str, G, output_dir: Path):
    dry_dir = output_dir / "dry_run" / workflow_name
    dry_dir.mkdir(parents=True, exist_ok=True)

    print(f"\n{'=' * 60}")
    print(f"Dry-run: {workflow_name}")
    print(f"Output:  {dry_dir}")
    print(f"{'=' * 60}")

    sessions      = get_sessions_for_workflow(G, workflow_name)
    mapping_names = list({s["mapping_name"] for s in sessions if s.get("mapping_name")})

    # ── SQL prompt files — one per mapping ───────────────────────────────────
    print(f"\n[SQL] {len(mapping_names)} mapping(s)")
    for mapping_name in mapping_names:
        subgraph = extract_mapping_subgraph(G, mapping_name)
        if not subgraph:
            print(f"  [SKIP] {mapping_name} — not found in KG")
            continue

        user_msg = json.dumps(
            {"subgraph": subgraph, "context_layer": get_sql_context()},
            indent=2, ensure_ascii=False,
        )
        content = build_prompt_file(
            label=f"SQL — {mapping_name}",
            system_prompt=SQL_SYSTEM_PROMPT,
            user_msg=user_msg,
        )
        out = dry_dir / f"prompt_sql_{mapping_name}.txt"
        out.write_text(content, encoding="utf-8")
        print(f"  -> {out.name}  ({len(content):,} chars)")

    # ── YAML prompt file ─────────────────────────────────────────────────────
    print(f"\n[YAML]")
    param_subgraph = extract_parameter_subgraph(G, workflow_name)
    user_msg = json.dumps(
        {"subgraph": param_subgraph, "context_layer": get_yaml_context()},
        indent=2, ensure_ascii=False,
    )
    content = build_prompt_file(
        label=f"YAML config — {workflow_name}",
        system_prompt=YAML_SYSTEM_PROMPT,
        user_msg=user_msg,
    )
    out = dry_dir / f"prompt_yaml_{workflow_name}.txt"
    out.write_text(content, encoding="utf-8")
    print(f"  -> {out.name}  ({len(content):,} chars)")

    # ── DAG prompt file ──────────────────────────────────────────────────────
    print(f"\n[DAG]")
    wf_subgraph = extract_workflow_subgraph(G, workflow_name)
    user_msg = json.dumps(
        {"subgraph": wf_subgraph, "context_layer": get_dag_context()},
        indent=2, ensure_ascii=False,
    )
    content = build_prompt_file(
        label=f"DAG — {workflow_name}",
        system_prompt=DAG_SYSTEM_PROMPT,
        user_msg=user_msg,
    )
    out = dry_dir / f"prompt_dag_{workflow_name}.txt"
    out.write_text(content, encoding="utf-8")
    print(f"  -> {out.name}  ({len(content):,} chars)")

    print(f"\n[DONE] {len(mapping_names) + 2} prompt file(s) saved to {dry_dir}")


# ─── Claude API call ──────────────────────────────────────────────────────────

def call_claude(client, system: str, user_msg: str, model: str) -> str:
    response = client.messages.create(
        model=model,
        max_tokens=8096,
        system=system,
        messages=[{"role": "user", "content": user_msg}],
    )
    return response.content[0].text


# ─── live conversion ──────────────────────────────────────────────────────────

def convert_workflow(workflow_name: str, G, client, model: str, output_dir: Path):
    print(f"\n{'=' * 60}")
    print(f"Converting: {workflow_name}")
    print(f"{'=' * 60}")

    sql_dir  = output_dir / "sql"
    yaml_dir = output_dir / "yaml"
    dag_dir  = output_dir / "dags"
    for d in (sql_dir, yaml_dir, dag_dir):
        d.mkdir(parents=True, exist_ok=True)

    sessions      = get_sessions_for_workflow(G, workflow_name)
    mapping_names = list({s["mapping_name"] for s in sessions if s.get("mapping_name")})

    print(f"\n[SQL] {len(mapping_names)} mapping(s) to convert")
    generated_sql_files: dict[str, str] = {}

    for mapping_name in mapping_names:
        print(f"  Generating SQL: {mapping_name}")
        subgraph = extract_mapping_subgraph(G, mapping_name)
        if not subgraph:
            print(f"    [SKIP] mapping not found in KG")
            continue

        user_msg = json.dumps(
            {"subgraph": subgraph, "context_layer": get_sql_context()},
            indent=2, ensure_ascii=False,
        )
        try:
            sql = call_claude(client, SQL_SYSTEM_PROMPT, user_msg, model)
            out = sql_dir / f"{mapping_name}.sql"
            out.write_text(sql, encoding="utf-8")
            generated_sql_files[mapping_name] = str(out)
            print(f"    -> {out.name}")
        except Exception as e:
            print(f"    [ERROR] {e}")

        time.sleep(0.5)

    print(f"\n[YAML] Generating config")
    param_subgraph = extract_parameter_subgraph(G, workflow_name)
    user_msg = json.dumps(
        {"subgraph": param_subgraph, "context_layer": get_yaml_context()},
        indent=2, ensure_ascii=False,
    )
    try:
        yaml_text = call_claude(client, YAML_SYSTEM_PROMPT, user_msg, model)
        out = yaml_dir / f"config_{workflow_name}.yaml"
        out.write_text(yaml_text, encoding="utf-8")
        print(f"  -> {out.name}")
    except Exception as e:
        print(f"  [ERROR] {e}")

    print(f"\n[DAG] Generating Airflow DAG")
    wf_subgraph = extract_workflow_subgraph(G, workflow_name)
    wf_subgraph["generated_sql_files"] = generated_sql_files
    user_msg = json.dumps(
        {"subgraph": wf_subgraph, "context_layer": get_dag_context()},
        indent=2, ensure_ascii=False,
    )
    try:
        dag_text = call_claude(client, DAG_SYSTEM_PROMPT, user_msg, model)
        out = dag_dir / f"dag_{workflow_name.lower()}.py"
        out.write_text(dag_text, encoding="utf-8")
        print(f"  -> {out.name}")
    except Exception as e:
        print(f"  [ERROR] {e}")

    print(f"\n[DONE] {workflow_name}")
    return generated_sql_files


# ─── main ─────────────────────────────────────────────────────────────────────

def main():
    ap = argparse.ArgumentParser(
        description="Informatica XML -> BQ SQL + YAML + Airflow DAG via KG + Claude"
    )
    ap.add_argument("--workflow",   help="Workflow name to convert (partial match OK)")
    ap.add_argument("--all",        action="store_true", help="Convert all workflows")
    ap.add_argument("--list",       action="store_true", help="List available workflow names")
    ap.add_argument("--dry-run",    action="store_true",
                    help="Save ready-to-paste prompt .txt files — no API key needed")
    ap.add_argument("--api-key",    default=os.getenv("ANTHROPIC_API_KEY"), help="Claude API key")
    ap.add_argument("--model",      default="claude-sonnet-5", help="Claude model ID")
    ap.add_argument("--output",     default="output", help="Output directory (default: ./output)")
    ap.add_argument("--parsed-dir", default="parsed_workflows",
                    help="Directory with parsed JSON files (default: ./parsed_workflows)")
    args = ap.parse_args()

    parsed_dir = Path(args.parsed_dir)
    if not parsed_dir.exists():
        sys.exit(f"Parsed directory not found: {parsed_dir}. Run parser.py first.")

    print(f"Building Knowledge Graph from {parsed_dir}...")
    G = build_graph(parsed_dir)
    print(f"  {G.number_of_nodes()} nodes | {G.number_of_edges()} edges")

    available  = list_workflow_names(G)
    output_dir = Path(args.output)

    if args.list:
        print("\nAvailable workflows:")
        for name in sorted(available):
            print(f"  {name}")
        return

    # Resolve target workflow(s)
    if args.all:
        targets = sorted(available)
    elif args.workflow:
        if args.workflow in available:
            targets = [args.workflow]
        else:
            matches = [w for w in available if args.workflow.lower() in w.lower()]
            if not matches:
                print(f"Workflow '{args.workflow}' not found. Available: {sorted(available)}")
                sys.exit(1)
            targets = [matches[0]]
            print(f"Matched: {targets[0]}")
    else:
        print("Specify --workflow <name>, --all, or --list")
        print(f"Available: {sorted(available)}")
        return

    # Dry-run: no API key needed
    if args.dry_run:
        for name in targets:
            dry_run_workflow(name, G, output_dir)
        print(f"\nDry-run complete. Open the .txt files in output/dry_run/ and paste into Claude.ai.")
        return

    # Live run: API key required
    if not args.api_key:
        sys.exit(
            "API key required for live conversion.\n"
            "Pass --api-key sk-ant-... or set ANTHROPIC_API_KEY.\n"
            "To run without a key, use --dry-run."
        )
    if anthropic is None:
        sys.exit("anthropic package required: pip install anthropic")

    client = anthropic.Anthropic(api_key=args.api_key)
    for name in targets:
        convert_workflow(name, G, client, args.model, output_dir)


if __name__ == "__main__":
    main()
