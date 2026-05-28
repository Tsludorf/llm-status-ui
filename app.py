from __future__ import annotations

import json
import socket
import sqlite3
import subprocess
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any
from urllib.parse import urlparse

import requests
from flask import Flask, jsonify, render_template, request

app = Flask(__name__)

HOST = "127.0.0.1"
PORT = 3811
REQUEST_TIMEOUT_SECONDS = 5
PORT_SCAN_TIMEOUT_SECONDS = 0.35
ANYTHINGLLM_BASE_URL = "http://127.0.0.1:3001"
ANYTHINGLLM_DEFAULT_WORKSPACE = "default"

SERVICES: list[dict[str, Any]] = [
    {
        "name": "AnythingLLM",
        "priority": 1,
        "base_url": "http://127.0.0.1:3001",
        "checks": [
            {"label": "Ping", "url": "http://127.0.0.1:3001/api/ping"},
            {"label": "Home", "url": "http://127.0.0.1:3001/"},
        ],
    },
    {
        "name": "Ollama",
        "priority": 2,
        "base_url": "http://127.0.0.1:11434",
        "checks": [
            {"label": "Tags", "url": "http://127.0.0.1:11434/api/tags"},
            {"label": "Loaded models", "url": "http://127.0.0.1:11434/api/ps"},
        ],
    },
    {
        "name": "n8n",
        "priority": 3,
        "base_url": "http://127.0.0.1:5678",
        "checks": [
            {"label": "Home", "url": "http://127.0.0.1:5678/"},
            {"label": "REST health", "url": "http://127.0.0.1:5678/rest/healthz"},
        ],
    },
    {
        "name": "Qdrant",
        "priority": 4,
        "base_url": "http://127.0.0.1:6333",
        "checks": [
            {"label": "Readyz", "url": "http://127.0.0.1:6333/readyz"},
            {"label": "Collections", "url": "http://127.0.0.1:6333/collections"},
        ],
    },
]

SNAPSHOT_PATH = Path(__file__).resolve().parent / "data" / "ports_snapshot.json"
SERVICE_STATE: dict[str, dict[str, Any]] = {}
LOCALWIKI_ROOT = Path("/home/loc-llm/warlock_ingester")
LOCALWIKI_VENV_PYTHON = LOCALWIKI_ROOT / ".venv" / "bin" / "python"
LOCALWIKI_DB = LOCALWIKI_ROOT / "localwiki_registry.db"
LOCALWIKI_ALLOWED_COMMANDS = {
    "status": ["-m", "src.cli", "status"],
    "help": ["-m", "src.cli", "help"],
    "collections_list": ["-m", "src.cli", "collections", "list"],
    "troubleshoot": ["-m", "src.cli", "troubleshoot"],
}
LOCALWIKI_DEFAULT_SOURCES_PATH = str(Path("~/Desktop/wiki_sources").expanduser())
SERVICE_RESTART_COMMANDS: dict[str, str] = {
    "AnythingLLM": "docker restart anythingllm || docker restart anything-llm || docker restart anything_llm",
    "Ollama": "pkill -f 'ollama serve' ; nohup ollama serve >/tmp/kilo/ollama.log 2>&1 </dev/null &",
    "n8n": "docker restart n8n || docker restart n8n-main || pkill -f 'n8n start' ; nohup n8n start >/tmp/kilo/n8n.log 2>&1 </dev/null &",
    "Qdrant": "docker restart qdrant || docker restart qdrant-main",
}


def now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def clip_text(value: str, limit: int = 450) -> str:
    if len(value) <= limit:
        return value
    return value[:limit] + " ...<truncated>"


def parse_response_text(response: requests.Response) -> Any:
    content_type = (response.headers.get("Content-Type") or "").lower()
    if "application/json" in content_type:
        try:
            return response.json()
        except Exception:
            return clip_text(response.text)
    return clip_text(response.text)


def check_endpoint(label: str, url: str) -> dict[str, Any]:
    started = time.perf_counter()
    try:
        response = requests.get(url, timeout=REQUEST_TIMEOUT_SECONDS)
        elapsed_ms = round((time.perf_counter() - started) * 1000, 2)
        body = parse_response_text(response)
        return {
            "label": label,
            "url": url,
            "ok": response.ok,
            "status_code": response.status_code,
            "latency_ms": elapsed_ms,
            "content_type": response.headers.get("Content-Type"),
            "body": body,
            "error": None,
        }
    except Exception as exc:
        elapsed_ms = round((time.perf_counter() - started) * 1000, 2)
        return {
            "label": label,
            "url": url,
            "ok": False,
            "status_code": None,
            "latency_ms": elapsed_ms,
            "content_type": None,
            "body": None,
            "error": repr(exc),
        }


def collect_ollama_extra() -> dict[str, Any]:
    result: dict[str, Any] = {"installed_models": [], "loaded_models": [], "errors": []}

    tags = check_endpoint("Tags", "http://127.0.0.1:11434/api/tags")
    if tags.get("ok") and isinstance(tags.get("body"), dict):
        models = tags["body"].get("models") or []
        result["installed_models"] = [
            {
                "name": m.get("name"),
                "size": m.get("size"),
                "family": (m.get("details") or {}).get("family"),
                "params": (m.get("details") or {}).get("parameter_size"),
                "quant": (m.get("details") or {}).get("quantization_level"),
            }
            for m in models
        ]
    elif tags.get("error"):
        result["errors"].append(tags["error"])

    ps = check_endpoint("Loaded", "http://127.0.0.1:11434/api/ps")
    if ps.get("ok") and isinstance(ps.get("body"), dict):
        models = ps["body"].get("models") or []
        result["loaded_models"] = [
            {
                "name": m.get("name"),
                "size_vram": m.get("size_vram"),
                "context_length": m.get("context_length"),
                "expires_at": m.get("expires_at"),
            }
            for m in models
        ]
    elif ps.get("error"):
        result["errors"].append(ps["error"])

    return result


def probe_services() -> list[dict[str, Any]]:
    probed: list[dict[str, Any]] = []
    ordered = sorted(SERVICES, key=lambda item: item["priority"])
    now_ts = time.time()

    for service in ordered:
        checks = [check_endpoint(c["label"], c["url"]) for c in service["checks"]]
        any_ok = any(check["ok"] for check in checks)
        status = "up" if any_ok else "down"

        state = SERVICE_STATE.get(service["name"], {})
        previous_status = state.get("status")
        up_since = state.get("up_since")
        last_change = state.get("last_change")

        if status != previous_status:
            last_change = now_ts
            if status == "up":
                up_since = now_ts
            else:
                up_since = None
        elif status == "up" and up_since is None:
            up_since = now_ts

        SERVICE_STATE[service["name"]] = {
            "status": status,
            "up_since": up_since,
            "last_change": last_change,
        }

        uptime_seconds = int(max(0, now_ts - up_since)) if up_since else 0
        parsed = urlparse(service["base_url"])
        service_port = parsed.port

        service_result: dict[str, Any] = {
            "name": service["name"],
            "priority": service["priority"],
            "base_url": service["base_url"],
            "port": service_port,
            "status": status,
            "uptime_seconds": uptime_seconds,
            "up_since": datetime.fromtimestamp(up_since, tz=timezone.utc).isoformat() if up_since else None,
            "last_change": datetime.fromtimestamp(last_change, tz=timezone.utc).isoformat() if last_change else None,
            "checks": checks,
            "all_errors": [c["error"] for c in checks if c["error"]],
        }

        if service["name"] == "Ollama":
            service_result["extra"] = collect_ollama_extra()

        probed.append(service_result)

    return probed


def list_open_ports() -> list[dict[str, Any]]:
    ports: list[dict[str, Any]] = []
    for port in [3001, 3811, 5678, 6333, 11434]:
        s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        s.settimeout(PORT_SCAN_TIMEOUT_SECONDS)
        start = time.perf_counter()
        try:
            rc = s.connect_ex(("127.0.0.1", port))
            latency_ms = round((time.perf_counter() - start) * 1000, 2)
            ports.append(
                {
                    "host": "127.0.0.1",
                    "port": port,
                    "open": rc == 0,
                    "latency_ms": latency_ms,
                }
            )
        finally:
            s.close()

    # Also include quick system-wide listening socket list for expansion
    try:
        cmd = ["bash", "-lc", "ss -ltnH | awk '{print $4}'"]
        out = subprocess.check_output(cmd, text=True, timeout=3)
        listeners = sorted(set(line.strip() for line in out.splitlines() if line.strip()))
    except Exception as exc:
        listeners = [f"error: {exc!r}"]

    ports.append({"system_listeners": listeners})
    return ports


def write_backup_snapshot(data: dict[str, Any]) -> None:
    SNAPSHOT_PATH.parent.mkdir(parents=True, exist_ok=True)
    SNAPSHOT_PATH.write_text(json.dumps(data, indent=2), encoding="utf-8")


def build_snapshot() -> dict[str, Any]:
    snapshot = {
        "generated_at": now_iso(),
        "services": probe_services(),
        "ports": list_open_ports(),
    }
    write_backup_snapshot(snapshot)
    return snapshot


def _run_localwiki_command(args: list[str]) -> dict[str, Any]:
    if not LOCALWIKI_VENV_PYTHON.exists():
        return {
            "ok": False,
            "exit_code": None,
            "stdout": "",
            "stderr": f"Virtualenv python not found at {LOCALWIKI_VENV_PYTHON}",
            "ran_at": now_iso(),
        }

    try:
        result = subprocess.run(
            [str(LOCALWIKI_VENV_PYTHON), *args],
            cwd=str(LOCALWIKI_ROOT),
            text=True,
            capture_output=True,
            timeout=120,
        )
        return {
            "ok": result.returncode == 0,
            "exit_code": result.returncode,
            "stdout": clip_text(result.stdout, 4000),
            "stderr": clip_text(result.stderr, 4000),
            "ran_at": now_iso(),
        }
    except Exception as exc:
        return {
            "ok": False,
            "exit_code": None,
            "stdout": "",
            "stderr": repr(exc),
            "ran_at": now_iso(),
        }


def _source_loaded_summary(conn: sqlite3.Connection, source_id: str, root_uri: str) -> dict[str, Any]:
    cur = conn.cursor()
    cur.execute(
        "SELECT source_item_id, display_uri, uri, status FROM source_items WHERE source_id = ?",
        (source_id,),
    )
    rows = cur.fetchall()
    loaded = [
        {
            "source_item_id": row[0],
            "display_uri": row[1],
            "uri": row[2],
            "status": row[3],
        }
        for row in rows
    ]

    loaded_uris = {item["uri"] for item in loaded if item.get("uri")}
    root = Path(root_uri)
    discovered: list[str] = []
    if root.exists():
        if root.is_file():
            discovered = [str(root.resolve())]
        elif root.is_dir():
            discovered = [str(p.resolve()) for p in root.rglob("*") if p.is_file()]

    not_loaded = [path for path in discovered if path not in loaded_uris]

    return {
        "loaded_count": len(loaded),
        "not_loaded_count": len(not_loaded),
        "loaded": loaded,
        "not_loaded": not_loaded,
    }


def collect_localwiki_status() -> dict[str, Any]:
    payload: dict[str, Any] = {
        "checked_at": now_iso(),
        "root": str(LOCALWIKI_ROOT),
        "venv_python": str(LOCALWIKI_VENV_PYTHON),
        "venv_ready": LOCALWIKI_VENV_PYTHON.exists(),
        "db_path": str(LOCALWIKI_DB),
        "db_exists": LOCALWIKI_DB.exists(),
        "sources": [],
        "totals": {
            "sources": 0,
            "source_items": 0,
            "loaded_completed": 0,
            "loaded_pending": 0,
            "loaded_other": 0,
            "not_loaded": 0,
        },
        "errors": [],
    }

    if not LOCALWIKI_DB.exists():
        return payload

    try:
        conn = sqlite3.connect(str(LOCALWIKI_DB))
        conn.row_factory = sqlite3.Row
        cur = conn.cursor()

        cur.execute("SELECT source_id, source_type, root_uri, display_name, added_at FROM sources ORDER BY added_at DESC")
        source_rows = cur.fetchall()
        payload["totals"]["sources"] = len(source_rows)

        for source in source_rows:
            summary = _source_loaded_summary(conn, source["source_id"], source["root_uri"])
            source_data = {
                "source_id": source["source_id"],
                "source_type": source["source_type"],
                "root_uri": source["root_uri"],
                "display_name": source["display_name"],
                "added_at": source["added_at"],
                **summary,
            }
            payload["sources"].append(source_data)

            payload["totals"]["source_items"] += source_data["loaded_count"]
            payload["totals"]["not_loaded"] += source_data["not_loaded_count"]
            for loaded_item in source_data["loaded"]:
                status = (loaded_item.get("status") or "").lower()
                if status == "completed":
                    payload["totals"]["loaded_completed"] += 1
                elif status == "pending":
                    payload["totals"]["loaded_pending"] += 1
                else:
                    payload["totals"]["loaded_other"] += 1

        conn.close()
    except Exception as exc:
        payload["errors"].append(repr(exc))

    return payload


def run_anythingllm_query(prompt: str, workspace_slug: str, api_key: str) -> dict[str, Any]:
    if not prompt.strip():
        return {"ok": False, "error": "Prompt is required"}

    url = f"{ANYTHINGLLM_BASE_URL}/api/v1/workspace/{workspace_slug}/chat"
    headers = {
        "Authorization": f"Bearer {api_key}",
        "Content-Type": "application/json",
    }
    payload = {
        "message": prompt,
        "mode": "query",
    }

    started = time.perf_counter()
    try:
        response = requests.post(url, headers=headers, json=payload, timeout=60)
        latency_ms = round((time.perf_counter() - started) * 1000, 2)
        body: Any
        try:
            body = response.json()
        except Exception:
            body = {"raw": clip_text(response.text, 4000)}

        text_answer = ""
        if isinstance(body, dict):
            text_answer = str(
                body.get("textResponse")
                or body.get("response")
                or body.get("text")
                or ""
            )

        return {
            "ok": response.ok,
            "status_code": response.status_code,
            "latency_ms": latency_ms,
            "answer": text_answer,
            "body": body,
            "error": None if response.ok else f"AnythingLLM returned HTTP {response.status_code}",
        }
    except Exception as exc:
        latency_ms = round((time.perf_counter() - started) * 1000, 2)
        return {
            "ok": False,
            "status_code": None,
            "latency_ms": latency_ms,
            "answer": "",
            "body": None,
            "error": repr(exc),
        }


def restart_service(service_name: str) -> dict[str, Any]:
    command = SERVICE_RESTART_COMMANDS.get(service_name)
    if not command:
        return {
            "ok": False,
            "exit_code": None,
            "stdout": "",
            "stderr": f"Unsupported service: {service_name}",
            "service": service_name,
            "ran_at": now_iso(),
        }

    started = time.perf_counter()
    try:
        result = subprocess.run(
            ["bash", "-lc", command],
            text=True,
            capture_output=True,
            timeout=60,
        )
        latency_ms = round((time.perf_counter() - started) * 1000, 2)
        return {
            "ok": result.returncode == 0,
            "exit_code": result.returncode,
            "stdout": clip_text(result.stdout, 4000),
            "stderr": clip_text(result.stderr, 4000),
            "service": service_name,
            "latency_ms": latency_ms,
            "ran_at": now_iso(),
        }
    except Exception as exc:
        latency_ms = round((time.perf_counter() - started) * 1000, 2)
        return {
            "ok": False,
            "exit_code": None,
            "stdout": "",
            "stderr": repr(exc),
            "service": service_name,
            "latency_ms": latency_ms,
            "ran_at": now_iso(),
        }


@app.route("/")
def index() -> str:
    return render_template(
        "landing.html",
        anythingllm_base_url=ANYTHINGLLM_BASE_URL,
        default_workspace=ANYTHINGLLM_DEFAULT_WORKSPACE,
    )


@app.route("/dashboard")
def dashboard() -> str:
    return render_template("index.html")


@app.route("/api/status")
def api_status():
    payload = build_snapshot()
    return jsonify(payload)


@app.route("/api/localwiki/status")
def api_localwiki_status():
    return jsonify(collect_localwiki_status())


@app.route("/api/localwiki/venv/start", methods=["POST"])
def api_localwiki_venv_start():
    # Lightweight check that executes inside the localwiki virtualenv.
    result = _run_localwiki_command(["-m", "src.cli", "status"])
    return jsonify(result)


@app.route("/api/localwiki/command", methods=["POST"])
def api_localwiki_command():
    body = request.get_json(silent=True) or {}
    command_key = str(body.get("command") or "")
    args = LOCALWIKI_ALLOWED_COMMANDS.get(command_key)
    if args is None:
        return jsonify({"ok": False, "error": "Unsupported command"}), 400

    result = _run_localwiki_command(args)
    result["command"] = command_key
    result["args"] = args
    return jsonify(result)


@app.route("/api/localwiki/sources/update", methods=["POST"])
def api_localwiki_sources_update():
    body = request.get_json(silent=True) or {}
    path_value = str(body.get("path") or LOCALWIKI_DEFAULT_SOURCES_PATH).strip()
    no_auto_ingest = bool(body.get("no_auto_ingest", False))

    expanded_path = str(Path(path_value).expanduser())
    args = ["-m", "src.cli", "sources", "update", "--path", expanded_path]
    if no_auto_ingest:
        args.append("--no-auto-ingest")

    result = _run_localwiki_command(args)
    result["command"] = "sources_update"
    result["path"] = expanded_path
    result["no_auto_ingest"] = no_auto_ingest
    return jsonify(result)


@app.route("/api/anythingllm/query", methods=["POST"])
def api_anythingllm_query():
    body = request.get_json(silent=True) or {}
    prompt = str(body.get("prompt") or "").strip()
    workspace_slug = str(body.get("workspace_slug") or ANYTHINGLLM_DEFAULT_WORKSPACE).strip()
    api_key = str(body.get("api_key") or "").strip()

    if not api_key:
        return jsonify({"ok": False, "error": "AnythingLLM API key is required"}), 400

    result = run_anythingllm_query(prompt, workspace_slug, api_key)
    result["workspace_slug"] = workspace_slug
    result["requested_at"] = now_iso()
    return jsonify(result), (200 if result.get("ok") else 502)


@app.route("/api/services/restart", methods=["POST"])
def api_service_restart():
    body = request.get_json(silent=True) or {}
    service_name = str(body.get("service") or "").strip()
    result = restart_service(service_name)
    return jsonify(result), (200 if result.get("ok") else 502)


if __name__ == "__main__":
    app.run(host=HOST, port=PORT, debug=False)
