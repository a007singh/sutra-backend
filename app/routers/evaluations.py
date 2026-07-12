"""
app/routers/evaluations.py — Evaluation suite and run management routes.
"""
import sys, os, uuid
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "../.."))

from fastapi import APIRouter, HTTPException
from fastapi.concurrency import run_in_threadpool
from pydantic import BaseModel
from typing import Optional, List

import db_utils_workflow_trigger_STABLE_1 as db_utils
import eval_engine

router = APIRouter()


@router.get("/health")
def eval_health():
    """Verify evaluations router is loaded and tables are accessible."""
    try:
        db_utils.TABLE_EVAL_SUITE.table_status
        suite_ok = True
    except Exception as e:
        suite_ok = str(e)
    try:
        db_utils.TABLE_EVAL_RUN.table_status
        run_ok = True
    except Exception as e:
        run_ok = str(e)
    return {
        "router": "evaluations",
        "eval_suites_table": suite_ok,
        "eval_runs_table":   run_ok,
    }


# ── Pydantic models ───────────────────────────────────────────────────────────

class ExpectedBehaviour(BaseModel):
    output_contains:     List[str] = []
    output_not_contains: List[str] = []
    tools_called:        List[str] = []
    hitl_triggered:      Optional[bool] = None
    completed:           bool = True


class TestCase(BaseModel):
    test_case_id:      Optional[str] = None
    name:              str
    input_prompt:      str
    expected:          ExpectedBehaviour = ExpectedBehaviour()
    scoring_method:    str = "llm_judge"   # "deterministic" | "llm_judge"
    judge_prompt:      str = ""
    hitl_auto_response: str = "yes"        # auto-answer for HITL during eval


class EvalSuiteUpdate(BaseModel):
    test_cases: List[TestCase]


# ── Routes — static before wildcard ──────────────────────────────────────────

@router.get("/{orch_id}/suite")
def get_suite(orch_id: str):
    """Returns the evaluation suite for an orchestrator."""
    orch = db_utils.get_orchestrator_by_id(orch_id)
    if not orch:
        raise HTTPException(status_code=404, detail="Orchestrator not found")
    return db_utils.get_eval_suite(orch_id)


@router.put("/{orch_id}/suite")
def save_suite(orch_id: str, body: EvalSuiteUpdate):
    """Creates or replaces the entire evaluation suite."""
    try:
        orch = db_utils.get_orchestrator_by_id(orch_id)
        if not orch:
            raise HTTPException(status_code=404, detail=f"Orchestrator not found: {orch_id}")

        test_cases = []
        for tc in body.test_cases:
            try:
                d = tc.model_dump()
            except AttributeError:
                d = tc.dict()
            if not d.get('test_case_id'):
                d['test_case_id'] = str(uuid.uuid4())
            test_cases.append(d)

        db_utils.save_eval_suite(orch_id, test_cases)
        return {"saved": True, "test_case_count": len(test_cases)}
    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"{type(e).__name__}: {str(e)}")


@router.post("/{orch_id}/suite/test-case")
def add_test_case(orch_id: str, body: TestCase):
    """Appends a single test case to the suite."""
    try:
        orch = db_utils.get_orchestrator_by_id(orch_id)
        if not orch:
            raise HTTPException(status_code=404, detail=f"Orchestrator not found: {orch_id}")

        suite = db_utils.get_eval_suite(orch_id)
        tcs   = suite.get('test_cases', [])

        # Pydantic v1/v2 compat
        try:
            tc = body.model_dump()
        except AttributeError:
            tc = body.dict()

        tc['test_case_id'] = str(uuid.uuid4())

        # Ensure nested expected is serializable dict
        if hasattr(tc.get('expected'), 'dict'):
            tc['expected'] = tc['expected'].dict()

        tcs.append(tc)
        db_utils.save_eval_suite(orch_id, tcs)
        return {"added": True, "test_case_id": tc['test_case_id']}
    except HTTPException:
        raise
    except Exception as e:
        import traceback
        detail = f"{type(e).__name__}: {str(e)}"
        print(f"add_test_case error: {detail}\n{traceback.format_exc()}")
        raise HTTPException(status_code=500, detail=detail)


@router.delete("/{orch_id}/suite/test-case/{tc_id}")
def delete_test_case(orch_id: str, tc_id: str):
    """Removes a single test case from the suite."""
    suite   = db_utils.get_eval_suite(orch_id)
    tcs     = suite.get('test_cases', [])
    updated = [t for t in tcs if t.get('test_case_id') != tc_id]
    if len(updated) == len(tcs):
        raise HTTPException(status_code=404, detail="Test case not found")
    db_utils.save_eval_suite(orch_id, updated)
    return {"deleted": True}


@router.post("/{orch_id}/run")
def run_evaluation(orch_id: str):
    """
    Starts an evaluation run asynchronously.
    Returns eval_run_id immediately — poll GET /runs/{id} for results.
    """
    orch = db_utils.get_orchestrator_by_id(orch_id)
    if not orch:
        raise HTTPException(status_code=404, detail="Orchestrator not found")

    suite = db_utils.get_eval_suite(orch_id)
    tcs   = suite.get('test_cases', [])
    if not tcs:
        raise HTTPException(status_code=400, detail="No test cases in suite — add at least one first")

    # Create run record
    run = db_utils.create_eval_run(orch_id, tcs)
    run_id = run['eval_run_id']

    # Start async runner
    eval_engine.run_eval_suite_async(run_id, orch_id, suite)

    return {"eval_run_id": run_id, "status": "RUNNING", "test_case_count": len(tcs)}


@router.get("/{orch_id}/runs")
def list_runs(orch_id: str):
    """Returns all eval runs for an orchestrator, newest first."""
    return db_utils.get_eval_runs(orch_id)


@router.get("/runs/{run_id}")
def get_run(run_id: str):
    """Returns a specific eval run (poll this for results)."""
    run = db_utils.get_eval_run_by_id(run_id)
    if not run:
        raise HTTPException(status_code=404, detail="Eval run not found")
    return run