#!/usr/bin/env python3
"""
FastAPI service wrapping the Informatica -> BigQuery conversion pipeline.

Start the server:
    uvicorn api:app --reload --port 8000

Then open http://localhost:8000 in your browser.

Endpoints:
    GET  /api/workflows   -- list all workflows in the KG
    POST /api/upload      -- upload XML file(s), parse, rebuild KG
    POST /api/dry-run     -- generate prompt .txt files (no API key needed)
    POST /api/convert     -- call Claude API, return SQL + YAML + DAG as ZIP
"""

import io
import json
import tempfile
import zipfile
from contextlib import asynccontextmanager
from pathlib import Path

from fastapi import FastAPI, File, Form, HTTPException, UploadFile
from fastapi.responses import FileResponse, JSONResponse, StreamingResponse
from fastapi.staticfiles import StaticFiles

from kg_builder import build_graph, list_workflow_names, list_workflows
from kg_extractors import (
    extract_mapping_subgraph,
    extract_parameter_subgraph,
    extract_workflow_subgraph,
    get_sessions_for_workflow,
)
from context_layer import get_dag_context, get_sql_context, get_yaml_context
from prompts import DAG_SYSTEM_PROMPT, SQL_SYSTEM_PROMPT, YAML_SYSTEM_PROMPT
from parser import parse_file
from converter import build_prompt_file, convert_workflow

BASE_DIR   = Path(__file__).parent
PARSED_DIR = BASE_DIR / "parsed_workflows"
STATIC_DIR = BASE_DIR / "static"

_graph = None


def _get_graph():
    return _graph


def _rebuild_graph():
    global _graph
    PARSED_DIR.mkdir(exist_ok=True)
    _graph = build_graph(PARSED_DIR)
    return _graph


@asynccontextmanager
async def lifespan(app: FastAPI):
    STATIC_DIR.mkdir(exist_ok=True)
    g = _rebuild_graph()
    print(f"KG ready: {g.number_of_nodes()} nodes, {g.number_of_edges()} edges")
    yield


app = FastAPI(
    title="Informatica to BigQuery Converter",
    description="Knowledge Graph + Claude API powered migration tool",
    version="1.0.0",
    lifespan=lifespan,
)

app.mount("/static", StaticFiles(directory=str(STATIC_DIR)), name="static")


@app.get("/", include_in_schema=False)
async def root():
    return FileResponse(STATIC_DIR / "index.html")


# ---------------------------------------------------------------------------
# GET /api/workflows
# ---------------------------------------------------------------------------

@app.get("/api/workflows")
async def api_workflows():
    """Return all workflows with metadata and current KG stats."""
    g = _get_graph()
    if g is None:
        raise HTTPException(503, "Knowledge graph not loaded yet.")

    result = []
    for wf in list_workflows(g):
        name = wf["name"]
        sessions = get_sessions_for_workflow(g, name)
        mapping_names = sorted({s["mapping_name"] for s in sessions if s.get("mapping_name")})
        result.append({
            "name":          name,
            "folder":        wf.get("folder", ""),
            "source_file":   wf.get("source_file", ""),
            "session_count": len(sessions),
            "mapping_count": len(mapping_names),
            "mappings":      mapping_names,
        })

    return JSONResponse({
        "workflows": sorted(result, key=lambda w: w["name"]),
        "kg_nodes":  g.number_of_nodes(),
        "kg_edges":  g.number_of_edges(),
    })


# ---------------------------------------------------------------------------
# POST /api/upload
# ---------------------------------------------------------------------------

@app.post("/api/upload")
async def api_upload(files: list[UploadFile] = File(...)):
    """
    Upload one or more Informatica XML files.
    Each file is parsed and saved to parsed_workflows/, then the KG is rebuilt.
    Returns per-file status and updated KG node/edge counts.
    """
    PARSED_DIR.mkdir(exist_ok=True)
    results = []

    for upload in files:
        fname = upload.filename or "upload.xml"
        if not fname.lower().endswith(".xml"):
            results.append({"file": fname, "status": "skipped", "reason": "Not an .xml file"})
            continue

        xml_path = BASE_DIR / fname
        try:
            raw = await upload.read()
            xml_path.write_bytes(raw)

            parsed = parse_file(xml_path)
            json_path = PARSED_DIR / (xml_path.stem + ".json")
            with open(json_path, "w", encoding="utf-8") as fh:
                json.dump(parsed, fh, indent=2, ensure_ascii=False)

            wf = parsed.get("workflow")
            results.append({
                "file":     fname,
                "status":   "ok",
                "workflow": wf["name"] if wf else None,
                "folder":   parsed["folder"]["name"],
                "mappings": len(parsed.get("mappings", [])),
                "sessions": len(parsed.get("sessions", [])),
            })
        except Exception as exc:
            results.append({"file": fname, "status": "error", "reason": str(exc)})

    g = _rebuild_graph()
    return JSONResponse({
        "results":  results,
        "kg_nodes": g.number_of_nodes(),
        "kg_edges": g.number_of_edges(),
    })


# ---------------------------------------------------------------------------
# POST /api/dry-run
# ---------------------------------------------------------------------------

@app.post("/api/dry-run")
async def api_dry_run(workflow_name: str = Form(...)):
    """
    Build the three prompt files (SQL, YAML, DAG) for the workflow and return
    them as a ZIP download. No API key required — paste the .txt files into
    Claude.ai manually, or use them for review.
    """
    g = _get_graph()
    if workflow_name not in list_workflow_names(g):
        raise HTTPException(404, f"Workflow '{workflow_name}' not found in the knowledge graph.")

    sessions      = get_sessions_for_workflow(g, workflow_name)
    mapping_names = list({s["mapping_name"] for s in sessions if s.get("mapping_name")})

    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w", zipfile.ZIP_DEFLATED) as zf:

        for mn in mapping_names:
            sg = extract_mapping_subgraph(g, mn)
            if not sg:
                continue
            user_msg = json.dumps(
                {"subgraph": sg, "context_layer": get_sql_context()},
                indent=2, ensure_ascii=False,
            )
            zf.writestr(
                f"prompt_sql_{mn}.txt",
                build_prompt_file(f"SQL -- {mn}", SQL_SYSTEM_PROMPT, user_msg),
            )

        param_sg = extract_parameter_subgraph(g, workflow_name)
        user_msg = json.dumps(
            {"subgraph": param_sg, "context_layer": get_yaml_context()},
            indent=2, ensure_ascii=False,
        )
        zf.writestr(
            f"prompt_yaml_{workflow_name}.txt",
            build_prompt_file(f"YAML config -- {workflow_name}", YAML_SYSTEM_PROMPT, user_msg),
        )

        wf_sg = extract_workflow_subgraph(g, workflow_name)
        user_msg = json.dumps(
            {"subgraph": wf_sg, "context_layer": get_dag_context()},
            indent=2, ensure_ascii=False,
        )
        zf.writestr(
            f"prompt_dag_{workflow_name}.txt",
            build_prompt_file(f"DAG -- {workflow_name}", DAG_SYSTEM_PROMPT, user_msg),
        )

    buf.seek(0)
    return StreamingResponse(
        buf,
        media_type="application/zip",
        headers={"Content-Disposition": f'attachment; filename="dry_run_{workflow_name}.zip"'},
    )


# ---------------------------------------------------------------------------
# POST /api/convert
# ---------------------------------------------------------------------------

@app.post("/api/convert")
async def api_convert(
    workflow_name: str = Form(...),
    api_key:       str = Form(...),
    model:         str = Form(default="claude-sonnet-5"),
):
    """
    Convert a workflow end-to-end via the Claude API.
    Returns a ZIP with generated .sql, .yaml, and .py DAG files.
    Expect 30-120 seconds depending on the number of mappings.
    """
    try:
        import anthropic
    except ImportError:
        raise HTTPException(500, "anthropic package not installed. Run: pip install anthropic")

    g = _get_graph()
    if workflow_name not in list_workflow_names(g):
        raise HTTPException(404, f"Workflow '{workflow_name}' not found in the knowledge graph.")

    api_key = api_key.strip()
    if not api_key.startswith("sk-ant-"):
        raise HTTPException(400, "Invalid API key — Claude keys start with 'sk-ant-'.")

    client = anthropic.Anthropic(api_key=api_key)

    with tempfile.TemporaryDirectory() as tmp:
        tmp_out = Path(tmp) / "output"
        try:
            convert_workflow(workflow_name, g, client, model, tmp_out)
        except Exception as exc:
            raise HTTPException(500, f"Conversion failed: {exc}")

        buf = io.BytesIO()
        with zipfile.ZipFile(buf, "w", zipfile.ZIP_DEFLATED) as zf:
            for fpath in sorted(tmp_out.rglob("*")):
                if fpath.is_file():
                    zf.write(fpath, fpath.relative_to(tmp_out))

    buf.seek(0)
    return StreamingResponse(
        buf,
        media_type="application/zip",
        headers={"Content-Disposition": f'attachment; filename="output_{workflow_name}.zip"'},
    )
