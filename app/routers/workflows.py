from fastapi import APIRouter, HTTPException, Depends
from pydantic import BaseModel
import sys, os
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "../.."))
import db_utils_workflow_trigger_STABLE_1 as db_utils
from auth import require_user, require_role, AuthContext

router = APIRouter()

class WorkflowCreate(BaseModel):
    name: str
    description: str

class WorkflowUpdate(BaseModel):
    name: str
    description: str

@router.get("/")
def list_workflows(ctx: AuthContext = Depends(require_user)):
    return db_utils.get_all_workflows()

@router.post("/", status_code=201)
def create_workflow(body: WorkflowCreate, ctx: AuthContext = Depends(require_role("OPERATOR", "ADMIN"))):
    return db_utils.create_workflow(body.name, body.description)

@router.put("/{workflow_id}")
def update_workflow(workflow_id: str, body: WorkflowUpdate, ctx: AuthContext = Depends(require_role("OPERATOR", "ADMIN"))):
    db_utils.update_workflow(workflow_id, body.name, body.description)
    return {"updated": True}

@router.delete("/{workflow_id}")
def delete_workflow(workflow_id: str, ctx: AuthContext = Depends(require_role("OPERATOR", "ADMIN"))):
    db_utils.delete_workflow(workflow_id)
    return {"deleted": True}