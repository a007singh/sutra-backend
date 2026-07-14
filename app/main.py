from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware
from app.routers import workflows, sub_agents, orchestrators, triggers, executions, settings
from fastapi import WebSocket
from app.ws.execution_ws import ws_execution_endpoint
from app.routers.mcp_servers import router as mcp_servers_router
from app.routers.evaluations import router as evaluations_router
from app.routers.approvals import router as approvals_router          # ← NEW
from app.trigger_poller import start_poller, stop_poller
from app.routers.backend_trace_router import router as trace_router
from app.routers.me import router as me_router
from app.routers.users_admin import router as users_admin_router
from app.routers.approver_routing import router as approver_routing_router
from app.routers.org_units_admin import router as org_units_admin_router
from app.routers.billing import router as billing_router
from app.routers.agent_performance import router as agent_performance_router
from app.routers.second_brain import router as second_brain_router
from app.routers.brain_connectors_router import router as brain_connectors_router
from brain_sync_scheduler import start_scheduler, stop_scheduler       # ← NEW (auto-sync)
import os

# Comma-separated list of allowed origins. Local dev default keeps localhost working.
_default_origins = "http://localhost:5173"
_allowed = os.environ.get("CORS_ALLOW_ORIGINS", _default_origins)
ALLOWED_ORIGINS = [o.strip() for o in _allowed.split(",") if o.strip()]

app = FastAPI(title="Agent Platform API", version="1.0.0")

app.add_middleware(
    CORSMiddleware,
    allow_origins=[
        "http://localhost:5173",
        "https://d24m9fdrzya7xz.cloudfront.net",   # your CloudFront domain
    ],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

app.include_router(workflows.router,     prefix="/api/workflows",     tags=["workflows"])
app.include_router(sub_agents.router,    prefix="/api/sub-agents",    tags=["sub-agents"])
app.include_router(orchestrators.router, prefix="/api/orchestrators", tags=["orchestrators"])
app.include_router(triggers.router,      prefix="/api/triggers",      tags=["triggers"])
app.include_router(executions.router,    prefix="/api/executions",    tags=["executions"])
app.include_router(settings.router,      prefix="/api/settings",      tags=["settings"])
app.include_router(mcp_servers_router,   prefix="/api/mcp-servers",   tags=["mcp-servers"])
app.include_router(evaluations_router,   prefix="/api/evaluations",   tags=["evaluations"])
app.include_router(approvals_router,     prefix="/api/approvals",     tags=["approvals"])  # ← NEW
app.include_router(trace_router)
app.include_router(me_router)
app.include_router(users_admin_router)
app.include_router(approver_routing_router)
app.include_router(org_units_admin_router)
app.include_router(billing_router)
app.include_router(agent_performance_router)
app.include_router(second_brain_router)
app.include_router(brain_connectors_router)

@app.get("/health")
def health(): return {"status": "ok"}

@app.on_event("startup")
async def startup_event():
    start_poller()
    start_scheduler()      # ← NEW: start connector auto-sync (in-process, dependency-free)

@app.on_event("shutdown")
async def shutdown_event():
    stop_poller()
    stop_scheduler()       # ← NEW: stop auto-sync cleanly on shutdown

@app.websocket("/ws/executions/{session_id}")
async def websocket_execution(websocket: WebSocket, session_id: str):
    await ws_execution_endpoint(websocket, session_id)
