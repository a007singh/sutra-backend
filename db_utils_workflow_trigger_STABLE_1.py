import boto3
import uuid
import json
import decimal
from datetime import datetime
from botocore.exceptions import ClientError

# Initialize DynamoDB
dynamodb = boto3.resource('dynamodb')

# TABLE REFERENCES
TABLE_WORKFLOW = dynamodb.Table('workflow-config')
TABLE_SUB_AGENT = dynamodb.Table('sub-agent-config')
TABLE_ORCHESTRATOR = dynamodb.Table('orchestrator-agent-config')
TABLE_TRIGGER = dynamodb.Table('trigger-config')
TABLE_EXECUTION = dynamodb.Table('execution-logs')
TABLE_SETTINGS     = dynamodb.Table('platform-settings')
TABLE_CONVERSATION = dynamodb.Table('conversations')
TABLE_MCP_SERVER          = dynamodb.Table('mcp-servers')
TABLE_INTEGRATION_CATALOG = dynamodb.Table('integration-catalog')
TABLE_TRIGGER_STATE       = dynamodb.Table('trigger-state')

def generate_id():
    return str(uuid.uuid4())

def get_timestamp():
    return datetime.utcnow().isoformat()

class DecimalEncoder(json.JSONEncoder):
    def default(self, obj):
        if isinstance(obj, decimal.Decimal): return float(obj)
        return super(DecimalEncoder, self).default(obj)

# --- WORKFLOW OPS ---
def create_workflow(name, description):
    item = {'workflow_id': generate_id(), 'name': name, 'description': description, 'created_at': get_timestamp()}
    TABLE_WORKFLOW.put_item(Item=item)
    return item

def update_workflow(workflow_id, name, description):
    TABLE_WORKFLOW.update_item(
        Key={'workflow_id': workflow_id},
        UpdateExpression="set #n=:n, description=:d",
        ExpressionAttributeNames={'#n': 'name'},
        ExpressionAttributeValues={':n': name, ':d': description}
    )

def get_all_workflows():
    try:
        response = TABLE_WORKFLOW.scan()
        items = response.get('Items', [])
        items.sort(key=lambda x: x.get('created_at', ''), reverse=True)
        return items
    except: return []

# --- SUB-AGENT OPS ---
def create_sub_agent(name, model_name, system_prompt, mcp_servers_json):
    item = {
        'sub_agent_id': generate_id(), 'sub_agent_name': name, 'model_name': model_name,
        'system_prompt': system_prompt, 'mcp_servers': mcp_servers_json, 'created_at': get_timestamp()
    }
    TABLE_SUB_AGENT.put_item(Item=item)
    return item

def update_sub_agent(sub_agent_id, name, model_name, system_prompt, mcp_servers_json):
    TABLE_SUB_AGENT.update_item(
        Key={'sub_agent_id': sub_agent_id},
        UpdateExpression="set sub_agent_name=:n, model_name=:m, system_prompt=:p, mcp_servers=:s",
        ExpressionAttributeValues={':n': name, ':m': model_name, ':p': system_prompt, ':s': mcp_servers_json}
    )

def get_all_sub_agents():
    try:
        response = TABLE_SUB_AGENT.scan()
        items = response.get('Items', [])
        items.sort(key=lambda x: x.get('created_at', ''), reverse=True)
        return items
    except: return []

def get_sub_agent_by_id(sub_agent_id):
    try: return TABLE_SUB_AGENT.get_item(Key={'sub_agent_id': sub_agent_id}).get('Item')
    except: return None

# --- ORCHESTRATOR OPS ---
def create_orchestrator(name, workflow_id, model_id, system_prompt, sub_agent_ids_list):
    item = {
        'orchestrator_agent_id': generate_id(), 'name': name, 'workflow_id': workflow_id,
        'model_id': model_id, 'system_prompt': system_prompt, 'sub_agents': sub_agent_ids_list,
        'created_at': get_timestamp()
    }
    TABLE_ORCHESTRATOR.put_item(Item=item)
    return item

def update_orchestrator(orch_id, name, workflow_id, model_id, system_prompt, sub_agent_ids_list):
    TABLE_ORCHESTRATOR.update_item(
        Key={'orchestrator_agent_id': orch_id},
        UpdateExpression="set #n=:n, workflow_id=:w, model_id=:m, system_prompt=:p, sub_agents=:s",
        ExpressionAttributeNames={'#n': 'name'},
        ExpressionAttributeValues={':n': name, ':w': workflow_id, ':m': model_id, ':p': system_prompt, ':s': sub_agent_ids_list}
    )

def update_orchestrator_approver_routing(orch_id, user_ids=None, org_unit_ids=None):
    """Phase 2.5a: patch the approver_routing onto an orchestrator. Does NOT
    touch name/model/prompt/sub_agents (dedicated patch, like governance).
    Pass empty lists to clear routing (removes the attribute)."""
    user_ids = list(user_ids or [])
    org_unit_ids = list(org_unit_ids or [])
    if not user_ids and not org_unit_ids:
        # clear routing entirely
        TABLE_ORCHESTRATOR.update_item(
            Key={'orchestrator_agent_id': orch_id},
            UpdateExpression="REMOVE approver_routing",
        )
        return {"user_ids": [], "org_unit_ids": []}
    routing = {"user_ids": user_ids, "org_unit_ids": org_unit_ids}
    TABLE_ORCHESTRATOR.update_item(
        Key={'orchestrator_agent_id': orch_id},
        UpdateExpression="SET approver_routing = :r",
        ExpressionAttributeValues={":r": routing},
    )
    return routing


def update_orchestrator_governance(orch_id, budget_daily_usd, budget_monthly_usd, roi_target):
    """Patch governance fields onto an existing orchestrator record.
    Called from the governance API — does NOT touch name/model/prompt/sub_agents.
    Accepts None to clear a field.
    """
    import decimal
    def _to_dec(v):
        return decimal.Decimal(str(v)) if v is not None else None

    expr_parts = []
    attr_vals  = {}
    remove_keys = []

    for field, val in [
        ("budget_daily_usd",   _to_dec(budget_daily_usd)),
        ("budget_monthly_usd", _to_dec(budget_monthly_usd)),
        ("roi_target",         _to_dec(roi_target)),
    ]:
        if val is not None:
            expr_parts.append(f"{field}=:{field}")
            attr_vals[f":{field}"] = val
        else:
            remove_keys.append(field)

    try:
        if expr_parts:
            TABLE_ORCHESTRATOR.update_item(
                Key={"orchestrator_agent_id": orch_id},
                UpdateExpression="SET " + ", ".join(expr_parts),
                ExpressionAttributeValues=attr_vals,
            )
        if remove_keys:
            TABLE_ORCHESTRATOR.update_item(
                Key={"orchestrator_agent_id": orch_id},
                UpdateExpression="REMOVE " + ", ".join(remove_keys),
            )
    except Exception as e:
        print(f"update_orchestrator_governance error: {e}")

def get_all_orchestrators():
    try:
        response = TABLE_ORCHESTRATOR.scan()
        items = response.get('Items', [])
        items.sort(key=lambda x: x.get('created_at', ''), reverse=True)
        return items
    except: return []

def resolve_approver_routing(orchestrator_id):
    """Phase 2.5a: return an orchestrator's approver_routing for stamping onto a
    new execution. Shape: {"user_ids":[...], "org_unit_ids":[...]} or None.
    Safe: any error or missing field -> None (execution simply gets no approver
    visibility, which is the safe default)."""
    try:
        if not orchestrator_id:
            return None
        orch = get_orchestrator_by_id(orchestrator_id)
        if not orch:
            return None
        routing = orch.get("approver_routing")
        if not routing:
            return None
        user_ids = routing.get("user_ids") or []
        org_unit_ids = routing.get("org_unit_ids") or []
        if not user_ids and not org_unit_ids:
            return None
        return {"user_ids": list(user_ids), "org_unit_ids": list(org_unit_ids)}
    except Exception as e:
        print(f"resolve_approver_routing error: {e}")
        return None


def get_orchestrator_by_id(orch_id):
    try: return TABLE_ORCHESTRATOR.get_item(Key={'orchestrator_agent_id': orch_id}).get('Item')
    except: return None

# --- TRIGGER OPS ---
def create_trigger(name, type, config_dict, target_orch_id,
                   router_agent_id=None, prompt_template=None):
    item = {
        'trigger_id': generate_id(), 'name': name, 'type': type,
        'config': json.dumps(config_dict), 'target_orchestrator_id': target_orch_id,
        'is_active': True, 'status': 'ACTIVE', 'created_at': get_timestamp()
    }
    if router_agent_id:
        item['router_agent_id'] = router_agent_id
    if prompt_template:
        item['prompt_template'] = prompt_template
    TABLE_TRIGGER.put_item(Item=item)
    return item

def get_all_triggers():
    try:
        response = TABLE_TRIGGER.scan()
        items = response.get('Items', [])
        for i in items:
            if isinstance(i.get('config'), str):
                try: i['config'] = json.loads(i['config'])
                except: pass
        return items
    except: return []

# --- EXECUTION LOG OPS ---
def create_async_execution(session_id, trigger_id, orchestrator_id, prompt="", conversation_id=None, tenant_id=None, visible_to_approvers=None):
    item = {
        'session_id':      session_id,
        'trigger_id':      trigger_id,
        'orchestrator_id': orchestrator_id,
        'status':          'RUNNING',
        'logs':            [],
        'human_question':  None,
        'prompt':          prompt,
        'start_time':      get_timestamp(),
        'conversation_id': conversation_id or session_id,
    }
    # D2a: stamp tenant when known (browser runs pass the caller's tenant).
    # Additive + optional — existing callers that omit it are unchanged.
    if tenant_id:
        item['tenant_id'] = tenant_id
    # Phase 2.5a: stamp approver-routing at creation (future-only visibility).
    # Copied from the orchestrator's approver_routing AS OF NOW. Executions from
    # untagged orchestrators carry nothing -> invisible to approvers (safe default).
    if visible_to_approvers and (visible_to_approvers.get("user_ids") or visible_to_approvers.get("org_unit_ids")):
        item['visible_to_approvers'] = visible_to_approvers
    TABLE_EXECUTION.put_item(Item=item)

def append_execution_log(session_id, log_msg):
    try:
        TABLE_EXECUTION.update_item(
            Key={'session_id': session_id},
            UpdateExpression="SET logs = list_append(if_not_exists(logs, :empty), :l)",
            ExpressionAttributeValues={':l': [log_msg], ':empty': []}
        )
    except: pass

def update_execution_status(session_id, status, human_question=None):
    try:
        expr = "SET #s = :s"
        vals = {':s': status}
        attr_names = {'#s': 'status'}
        if human_question:
            expr += ", human_question = :hq"
            vals[':hq'] = human_question
        TABLE_EXECUTION.update_item(
            Key={'session_id': session_id},
            UpdateExpression=expr,
            ExpressionAttributeNames=attr_names,
            ExpressionAttributeValues=vals
        )
    except Exception as e:
        print(f"DB Error: {e}")

def get_recent_executions():
    """
    Paginated scan of execution-logs table.
    Follows LastEvaluatedKey so new executions are never missed.
    Sorted by start_time desc.

    NOTE: execution-logs stores full log arrays — rows can be large.
    Pagination is critical here; single-page scan routinely misses items
    once the table exceeds ~100 executions with full traces.
    """
    try:
        items  = []
        # Projection: exclude logs array for list views (logs fetched on demand)
        kwargs = {
            'ProjectionExpression': (
                'session_id, orchestrator_id, trigger_id, #st, '
                'start_time, end_time, prompt, cost_usd, '
                'input_tokens, output_tokens, total_tokens, '
                'conversation_id, human_question, tenant_id, '
                'visible_to_approvers'
            ),
            'ExpressionAttributeNames': {'#st': 'status'},
        }
        while True:
            response = TABLE_EXECUTION.scan(**kwargs)
            items.extend(response.get('Items', []))
            last_key = response.get('LastEvaluatedKey')
            if not last_key:
                break
            kwargs['ExclusiveStartKey'] = last_key

        items.sort(key=lambda x: x.get('start_time', ''), reverse=True)
        return [_convert_decimals(i) for i in items]
    except Exception as e:
        print(f"get_recent_executions error: {e}")
        return []

def update_execution_completion(session_id, input_tokens, output_tokens, total_tokens, cost_usd):
    try:
        TABLE_EXECUTION.update_item(
            Key={'session_id': session_id},
            UpdateExpression="SET input_tokens=:i, output_tokens=:o, total_tokens=:t, cost_usd=:c, end_time=:e",
            ExpressionAttributeValues={
                ':i': input_tokens,
                ':o': output_tokens,
                ':t': total_tokens,
                ':c': str(cost_usd),
                ':e': get_timestamp(),
            }
        )
    except Exception as ex:
        print(f"update_execution_completion error: {ex}")

def delete_workflow(workflow_id):
    try:
        TABLE_WORKFLOW.delete_item(Key={'workflow_id': workflow_id})
        return True
    except Exception as e:
        print(f"delete_workflow error: {e}")
        return False

def delete_sub_agent(sub_agent_id):
    try:
        TABLE_SUB_AGENT.delete_item(Key={'sub_agent_id': sub_agent_id})
        return True
    except Exception as e:
        print(f"delete_sub_agent error: {e}")
        return False

def delete_orchestrator(orchestrator_id):
    try:
        TABLE_ORCHESTRATOR.delete_item(Key={'orchestrator_agent_id': orchestrator_id})
        return True
    except Exception as e:
        print(f"delete_orchestrator error: {e}")
        return False

def delete_trigger(trigger_id):
    try:
        TABLE_TRIGGER.delete_item(Key={'trigger_id': trigger_id})
        return True
    except Exception as e:
        print(f"delete_trigger error: {e}")
        return False

def get_settings():
    try:
        response = TABLE_SETTINGS.get_item(Key={'settings_id': 'global'})
        item = response.get('Item', {})
        return _convert_decimals(item)
    except:
        return {}

def _convert_decimals(obj):
    if isinstance(obj, decimal.Decimal):
        return float(obj)
    if isinstance(obj, dict):
        return {k: _convert_decimals(v) for k, v in obj.items()}
    if isinstance(obj, list):
        return [_convert_decimals(i) for i in obj]
    return obj

def save_settings(settings_dict):
    try:
        settings_dict['settings_id'] = 'global'
        # Convert all floats to Decimal recursively for DynamoDB
        clean = _convert_floats(settings_dict)
        TABLE_SETTINGS.put_item(Item=clean)
        return True
    except Exception as e:
        print(f"save_settings error: {e}")
        return False

def _convert_floats(obj):
    if isinstance(obj, float):
        return decimal.Decimal(str(obj))
    if isinstance(obj, dict):
        return {k: _convert_floats(v) for k, v in obj.items()}
    if isinstance(obj, list):
        return [_convert_floats(i) for i in obj]
    return obj

def get_workflow_by_id(workflow_id):
    try:
        return TABLE_WORKFLOW.get_item(Key={'workflow_id': workflow_id}).get('Item')
    except:
        return None

# ── CONVERSATIONS TABLE OPS ───────────────────────────────────────────────

def upsert_conversation(conversation_id, title, orchestrator_id, orchestrator_name="", tenant_id=None, visible_to_approvers=None):
    """Creates conversation record if not exists.
    If it already exists, increments message_count and updates updated_at.
    conversation_id = first session_id of the chat (set by backend on first send).
    tenant_id (D2a): stamped on creation so the sidebar tenant-scoping works for
    new conversations. Optional + additive — omitting it preserves prior behavior.
    """
    now = get_timestamp()
    try:
        _item = {
                'conversation_id':   conversation_id,
                'title':             title[:60] if title else 'Untitled',
                'orchestrator_id':   orchestrator_id,
                'orchestrator_name': orchestrator_name,
                'status':            'RUNNING',
                'created_at':        now,
                'updated_at':        now,
                'message_count':     1,
            }
        if tenant_id:
            _item['tenant_id'] = tenant_id
        if visible_to_approvers and (visible_to_approvers.get("user_ids") or visible_to_approvers.get("org_unit_ids")):
            _item['visible_to_approvers'] = visible_to_approvers
        TABLE_CONVERSATION.put_item(
            Item=_item,
            ConditionExpression='attribute_not_exists(conversation_id)'
        )
    except ClientError as e:
        if e.response['Error']['Code'] == 'ConditionalCheckFailedException':
            # Already exists — update updated_at, status and increment message_count
            try:
                TABLE_CONVERSATION.update_item(
                    Key={'conversation_id': conversation_id},
                    UpdateExpression='SET updated_at=:u, message_count = if_not_exists(message_count, :z) + :one, #st=:s',
                    ExpressionAttributeNames={'#st': 'status'},
                    ExpressionAttributeValues={':u': now, ':one': 1, ':z': 0, ':s': 'RUNNING'}
                )
            except Exception as ex:
                print(f"upsert_conversation update error: {ex}")
        else:
            print(f"upsert_conversation error: {e}")

def update_conversation_status(conversation_id, status):
    """Called when an execution in this conversation completes/fails/cancels."""
    try:
        TABLE_CONVERSATION.update_item(
            Key={'conversation_id': conversation_id},
            UpdateExpression='SET #st=:s, updated_at=:u',
            ExpressionAttributeNames={'#st': 'status'},
            ExpressionAttributeValues={':s': status, ':u': get_timestamp()}
        )
    except Exception as e:
        print(f"update_conversation_status error: {e}")

def get_all_conversations(limit=50):
    """
    Paginated scan of conversations table.
    Follows LastEvaluatedKey so no items are silently dropped.
    Sorted by updated_at desc, capped at `limit`.
    """
    try:
        items  = []
        kwargs = {}
        while True:
            response = TABLE_CONVERSATION.scan(**kwargs)
            items.extend(response.get('Items', []))
            last_key = response.get('LastEvaluatedKey')
            if not last_key:
                break
            kwargs['ExclusiveStartKey'] = last_key

        items.sort(key=lambda x: x.get('updated_at', ''), reverse=True)
        return [_convert_decimals(i) for i in items[:limit]]
    except Exception as e:
        print(f"get_all_conversations error: {e}")
        return []

def get_conversation_by_id(conversation_id):
    """O(1) get conversation metadata."""
    try:
        resp = TABLE_CONVERSATION.get_item(Key={'conversation_id': conversation_id})
        item = resp.get('Item')
        return _convert_decimals(item) if item else None
    except Exception as e:
        print(f"get_conversation_by_id error: {e}")
        return None

def get_runs_by_conversation(conversation_id):
    """Returns ALL execution runs for a conversation, sorted by start_time asc.
    Uses paginated scan so runs are never truncated when the execution-logs
    table exceeds DynamoDB's 1 MB per-page limit.
    Excludes logs for speed — caller fetches logs separately if needed.
    """
    try:
        items  = []
        kwargs = {
            'FilterExpression':          'conversation_id = :cid',
            'ProjectionExpression':      'session_id, orchestrator_id, #st, start_time, prompt, cost_usd, input_tokens, output_tokens, total_tokens, conversation_id',
            'ExpressionAttributeNames':  {'#st': 'status'},
            'ExpressionAttributeValues': {':cid': conversation_id},
        }
        while True:
            response = TABLE_EXECUTION.scan(**kwargs)
            items.extend(response.get('Items', []))
            last_key = response.get('LastEvaluatedKey')
            if not last_key:
                break
            kwargs['ExclusiveStartKey'] = last_key
        items.sort(key=lambda x: x.get('start_time', ''))
        return [_convert_decimals(i) for i in items]
    except Exception as e:
        print(f"get_runs_by_conversation error: {e}")
        return []

def get_execution_by_id(session_id):
    try:
        response = TABLE_EXECUTION.get_item(Key={'session_id': session_id})
        item = response.get('Item')
        if item:
            return _convert_decimals(item)
        return None
    except Exception as e:
        print(f"get_execution_by_id error: {e}")
        return None

# ── MCP SERVER OPS ────────────────────────────────────────────────────────

def get_all_mcp_servers():
    """Returns all registered MCP servers, sorted by created_at desc."""
    try:
        response = TABLE_MCP_SERVER.scan()
        items = response.get('Items', [])
        items.sort(key=lambda x: x.get('created_at', ''), reverse=True)
        return [_convert_decimals(i) for i in items]
    except Exception as e:
        print(f"get_all_mcp_servers error: {e}")
        return []

def get_mcp_server_by_id(mcp_server_id):
    """O(1) get MCP server by ID."""
    try:
        resp = TABLE_MCP_SERVER.get_item(Key={'mcp_server_id': mcp_server_id})
        item = resp.get('Item')
        return _convert_decimals(item) if item else None
    except Exception as e:
        print(f"get_mcp_server_by_id error: {e}")
        return None

def create_mcp_server(name, description, url, transport_type, target_prefix,
                      auth_type="cognito_m2m", tools_discovered=None, auth_config=None):
    """Register a new MCP server in the catalog.
    auth_config: dict with token/credentials — stored as JSON, never in sub-agent config.
    """
    item = {
        'mcp_server_id':    generate_id(),
        'name':             name,
        'description':      description,
        'url':              url,
        'transport_type':   transport_type,
        'target_prefix':    target_prefix,
        'auth_type':        auth_type,
        'auth_config':      json.dumps(auth_config or {}),
        'status':           'ACTIVE',
        'tools_discovered': json.dumps(tools_discovered or []),
        'tool_count':       len(tools_discovered or []),
        'created_at':       get_timestamp(),
        'updated_at':       get_timestamp(),
    }
    TABLE_MCP_SERVER.put_item(Item=item)
    return _convert_decimals(item)

def update_mcp_server(mcp_server_id, name, description, url, transport_type, target_prefix):
    try:
        TABLE_MCP_SERVER.update_item(
            Key={'mcp_server_id': mcp_server_id},
            UpdateExpression='SET #n=:n, description=:d, #u=:u, transport_type=:t, target_prefix=:p, updated_at=:ts',
            ExpressionAttributeNames={'#n': 'name', '#u': 'url'},
            ExpressionAttributeValues={
                ':n': name, ':d': description, ':u': url,
                ':t': transport_type, ':p': target_prefix,
                ':ts': get_timestamp(),
            }
        )
    except Exception as e:
        print(f"update_mcp_server error: {e}")

def update_mcp_server_tools(mcp_server_id, tools_discovered, status='ACTIVE'):
    """Called after a successful tool discovery / connection test."""
    try:
        TABLE_MCP_SERVER.update_item(
            Key={'mcp_server_id': mcp_server_id},
            UpdateExpression='SET tools_discovered=:t, tool_count=:c, #st=:s, updated_at=:ts',
            ExpressionAttributeNames={'#st': 'status'},
            ExpressionAttributeValues={
                ':t':  json.dumps(tools_discovered),
                ':c':  len(tools_discovered),
                ':s':  status,
                ':ts': get_timestamp(),
            }
        )
    except Exception as e:
        print(f"update_mcp_server_tools error: {e}")

def delete_mcp_server(mcp_server_id):
    try:
        TABLE_MCP_SERVER.delete_item(Key={'mcp_server_id': mcp_server_id})
        return True
    except Exception as e:
        print(f"delete_mcp_server error: {e}")
        return False

# ── INTEGRATION CATALOG OPS ───────────────────────────────────────────────

def get_all_catalog_integrations():
    """Returns all platform-level integration templates (read-only catalog)."""
    try:
        response = TABLE_INTEGRATION_CATALOG.scan()
        items    = response.get('Items', [])
        result   = []
        for i in items:
            item = dict(i)
            # Parse JSON fields back to lists/dicts
            for field in ('known_tools', 'auth_schema', 'tags'):
                if isinstance(item.get(field), str):
                    try: item[field] = json.loads(item[field])
                    except: item[field] = []
            result.append(_convert_decimals(item))
        result.sort(key=lambda x: (x.get('category', ''), x.get('name', '')))
        return result
    except Exception as e:
        print(f"get_all_catalog_integrations error: {e}")
        return []

def get_catalog_integration(integration_id: str):
    """O(1) fetch a single catalog entry by ID."""
    try:
        resp = TABLE_INTEGRATION_CATALOG.get_item(Key={'integration_id': integration_id})
        item = resp.get('Item')
        if not item:
            return None
        item = dict(item)
        for field in ('known_tools', 'auth_schema', 'tags'):
            if isinstance(item.get(field), str):
                try: item[field] = json.loads(item[field])
                except: item[field] = []
        return _convert_decimals(item)
    except Exception as e:
        print(f"get_catalog_integration error: {e}")
        return None

def get_all_mcp_servers_for_tenant(tenant_id: str = "default"):
    """Returns all MCP servers for a given tenant (default = single-tenant mode)."""
    try:
        # Scan with filter — for now all rows; add tenant_id filter when multi-tenancy is enabled
        response = TABLE_MCP_SERVER.scan()
        items    = response.get('Items', [])
        items.sort(key=lambda x: x.get('created_at', ''), reverse=True)
        return [_convert_decimals(i) for i in items]
    except Exception as e:
        print(f"get_all_mcp_servers_for_tenant error: {e}")
        return []
# ── TRIGGER EXTENDED OPS ─────────────────────────────────────────────────────

def get_trigger_by_id(trigger_id):
    """O(1) fetch a single trigger record."""
    try:
        resp = TABLE_TRIGGER.get_item(Key={'trigger_id': trigger_id})
        item = resp.get('Item')
        if item and isinstance(item.get('config'), str):
            try: item['config'] = json.loads(item['config'])
            except: pass
        return item
    except Exception as e:
        print(f"get_trigger_by_id error: {e}")
        return None

def update_trigger(trigger_id, name, type, config_dict,
                   target_orch_id, router_agent_id=None,
                   prompt_template=None, status=None):
    """Full update of a trigger record. All new fields are optional."""
    try:
        parts      = ['#n=:n', '#t=:t', 'config=:c', 'target_orchestrator_id=:o']
        attr_names = {'#n': 'name', '#t': 'type'}
        attr_vals  = {
            ':n': name,
            ':t': type,
            ':c': json.dumps(config_dict) if isinstance(config_dict, dict) else config_dict,
            ':o': target_orch_id,
        }
        if router_agent_id is not None:
            parts.append('router_agent_id=:r')
            attr_vals[':r'] = router_agent_id
        if prompt_template is not None:
            parts.append('prompt_template=:pt')
            attr_vals[':pt'] = prompt_template
        if status is not None:
            parts.append('#s=:s')
            attr_names['#s'] = 'status'
            attr_vals[':s'] = status
        TABLE_TRIGGER.update_item(
            Key={'trigger_id': trigger_id},
            UpdateExpression='SET ' + ', '.join(parts),
            ExpressionAttributeNames=attr_names,
            ExpressionAttributeValues=attr_vals,
        )
    except Exception as e:
        print(f"update_trigger error: {e}")

def update_trigger_status(trigger_id, status):
    """Pause or resume a trigger. status: 'ACTIVE' | 'PAUSED'"""
    try:
        TABLE_TRIGGER.update_item(
            Key={'trigger_id': trigger_id},
            UpdateExpression='SET #s=:s, is_active=:a',
            ExpressionAttributeNames={'#s': 'status'},
            ExpressionAttributeValues={':s': status, ':a': status == 'ACTIVE'},
        )
    except Exception as e:
        print(f"update_trigger_status error: {e}")

def update_trigger_last_fired(trigger_id, last_status="OK"):
    """Stamp last_fired_at and last_status after a trigger fires."""
    try:
        TABLE_TRIGGER.update_item(
            Key={'trigger_id': trigger_id},
            UpdateExpression='SET last_fired_at=:t, last_status=:s',
            ExpressionAttributeValues={':t': get_timestamp(), ':s': last_status},
        )
    except Exception as e:
        print(f"update_trigger_last_fired error: {e}")

def get_trigger_state(trigger_id):
    """Read polling checkpoint/state for a trigger."""
    try:
        resp = TABLE_TRIGGER_STATE.get_item(Key={'trigger_id': trigger_id})
        return resp.get('Item') or {}
    except:
        return {}

def set_trigger_state(trigger_id, state_dict):
    """Save polling checkpoint/state for a trigger."""
    try:
        item = {'trigger_id': trigger_id, 'updated_at': get_timestamp()}
        item.update(state_dict)
        TABLE_TRIGGER_STATE.put_item(Item=item)
    except Exception as e:
        print(f"set_trigger_state error: {e}")

def get_active_triggers():
    """Returns all triggers that are ACTIVE (status=ACTIVE or legacy is_active=True)."""
    try:
        all_triggers = get_all_triggers()
        return [
            t for t in all_triggers
            if t.get('status') == 'ACTIVE' or t.get('is_active', False)
        ]
    except:
        return []

# ── AGENTCORE MEMORY — PER-ORCHESTRATOR ──────────────────────────────────────

def update_orchestrator_memory_id(orch_id: str, memory_id: str) -> None:
    """
    Stores (or clears) the AgentCore Memory ID on an orchestrator record.
    Called from PATCH /api/orchestrators/{id}/memory — never from PUT update.
    This keeps memory config completely separate from the main update path.
    Pass memory_id="" to clear/disable memory for this orchestrator.
    """
    try:
        if memory_id:
            TABLE_ORCHESTRATOR.update_item(
                Key={"orchestrator_agent_id": orch_id},
                UpdateExpression="SET agentcore_memory_id = :m",
                ExpressionAttributeValues={":m": memory_id},
            )
        else:
            # Clear the field
            TABLE_ORCHESTRATOR.update_item(
                Key={"orchestrator_agent_id": orch_id},
                UpdateExpression="REMOVE agentcore_memory_id",
            )
        print(f"update_orchestrator_memory_id: {orch_id[:8]}... → {memory_id or '(cleared)'}")
    except Exception as e:
        print(f"update_orchestrator_memory_id error: {e}")

# ── EVALUATION SUITES & RUNS ──────────────────────────────────────────────────

TABLE_EVAL_SUITE = dynamodb.Table('eval-suites')
TABLE_EVAL_RUN   = dynamodb.Table('eval-runs')

def get_eval_suite(orch_id: str) -> dict:
    """Returns the evaluation suite for an orchestrator, or empty suite."""
    try:
        resp = TABLE_EVAL_SUITE.get_item(Key={'orchestrator_id': orch_id})
        item = resp.get('Item')
        if not item:
            return {'orchestrator_id': orch_id, 'test_cases': []}
        # Parse test_cases if stored as JSON string
        if isinstance(item.get('test_cases'), str):
            try: item['test_cases'] = json.loads(item['test_cases'])
            except: item['test_cases'] = []
        return _convert_decimals(item)
    except Exception as e:
        print(f"get_eval_suite error: {e}")
        return {'orchestrator_id': orch_id, 'test_cases': []}

def save_eval_suite(orch_id: str, test_cases: list) -> None:
    """Upserts the evaluation suite for an orchestrator."""
    try:
        TABLE_EVAL_SUITE.put_item(Item={
            'orchestrator_id': orch_id,
            'test_cases':      json.dumps(test_cases),
            'updated_at':      get_timestamp(),
        })
    except Exception as e:
        print(f"save_eval_suite error: {e}")

def create_eval_run(orch_id: str, suite_snapshot: list) -> dict:
    """Creates a new eval run record with RUNNING status."""
    run_id = generate_id()
    item   = {
        'eval_run_id':    run_id,
        'orchestrator_id': orch_id,
        'status':         'RUNNING',
        'test_cases':     json.dumps(suite_snapshot),
        'results':        '[]',
        'score':          None,
        'pass_count':     0,
        'fail_count':     0,
        'regression':     False,
        'created_at':     get_timestamp(),
    }
    TABLE_EVAL_RUN.put_item(Item=item)
    return item

def update_eval_run(run_id: str, status: str, results: list,
                    pass_count: int, fail_count: int,
                    score: float, regression: bool) -> None:
    """Writes final results to an eval run."""
    try:
        TABLE_EVAL_RUN.update_item(
            Key={'eval_run_id': run_id},
            UpdateExpression=(
                'SET #s=:s, results=:r, pass_count=:pc, fail_count=:fc, '
                '#sc=:sc, regression=:reg, completed_at=:ca'
            ),
            ExpressionAttributeNames={'#s': 'status', '#sc': 'score'},
            ExpressionAttributeValues={
                ':s':   status,
                ':r':   json.dumps(results),
                ':pc':  pass_count,
                ':fc':  fail_count,
                ':sc':  _convert_floats({'v': score})['v'] if score is not None else None,
                ':reg': regression,
                ':ca':  get_timestamp(),
            },
        )
    except Exception as e:
        print(f"update_eval_run error: {e}")

def get_eval_runs(orch_id: str) -> list:
    """Returns all eval runs for an orchestrator, newest first."""
    try:
        resp  = TABLE_EVAL_RUN.scan(
            FilterExpression='orchestrator_id = :o',
            ExpressionAttributeValues={':o': orch_id},
        )
        items = resp.get('Items', [])
        # Paginate
        while 'LastEvaluatedKey' in resp:
            resp  = TABLE_EVAL_RUN.scan(
                FilterExpression='orchestrator_id = :o',
                ExpressionAttributeValues={':o': orch_id},
                ExclusiveStartKey=resp['LastEvaluatedKey'],
            )
            items += resp.get('Items', [])
        for item in items:
            for f in ('results', 'test_cases'):
                if isinstance(item.get(f), str):
                    try: item[f] = json.loads(item[f])
                    except: item[f] = []
        items.sort(key=lambda x: x.get('created_at', ''), reverse=True)
        return [_convert_decimals(i) for i in items]
    except Exception as e:
        print(f"get_eval_runs error: {e}")
        return []

def get_eval_run_by_id(run_id: str) -> dict:
    """O(1) fetch a single eval run."""
    try:
        resp = TABLE_EVAL_RUN.get_item(Key={'eval_run_id': run_id})
        item = resp.get('Item')
        if not item:
            return None
        for f in ('results', 'test_cases'):
            if isinstance(item.get(f), str):
                try: item[f] = json.loads(item[f])
                except: item[f] = []
        return _convert_decimals(item)
    except Exception as e:
        print(f"get_eval_run_by_id error: {e}")
        return None

# ═══════════════════════════════════════════════════════════════════════════════
# APPROVAL TOKEN OPS
# ─────────────────────────────────────────────────────────────────────────────
# HOW TO ADD: append this entire block to the bottom of
# db_utils_workflow_trigger_STABLE_1.py
#
# BEFORE FIRST RUN — create the DynamoDB table once:
#   aws dynamodb create-table \
#     --table-name approval-tokens \
#     --attribute-definitions AttributeName=token,AttributeType=S \
#     --key-schema AttributeName=token,KeyType=HASH \
#     --billing-mode PAY_PER_REQUEST \
#     --region us-east-1
# ═══════════════════════════════════════════════════════════════════════════════

TABLE_APPROVAL_TOKEN = dynamodb.Table('approval-tokens')


def create_approval_token(session_id: str,
                          approver_email: str,
                          approver_phone: str = '',
                          question: str = '',
                          context: str = '{}',
                          expires_hours: int = 24) -> dict:
    """
    Creates a UUID-v4 approval token bound to one session + one approver.
    Returns the full item dict (caller needs token value to build the email link).
    """
    from datetime import timedelta
    token_val  = str(uuid.uuid4())
    now        = datetime.utcnow()
    expires_at = (now + timedelta(hours=expires_hours)).isoformat()

    item = {
        'token':                 token_val,
        'session_id':            session_id,
        'approver_email':        approver_email,
        'question':              question,
        'context':               context,
        'created_at':            now.isoformat(),
        'expires_at':            expires_at,
        'status':                'PENDING',
    }
    # Only include optional phone if provided — DynamoDB rejects empty strings
    # in some configurations; omit rather than store blank.
    if approver_phone:
        item['approver_phone'] = approver_phone

    TABLE_APPROVAL_TOKEN.put_item(Item=item)
    return item


def get_approval_token(token: str) -> dict | None:
    """O(1) fetch a single token record. Returns None if not found."""
    try:
        resp = TABLE_APPROVAL_TOKEN.get_item(Key={'token': token})
        return resp.get('Item')
    except Exception as e:
        print(f"get_approval_token error: {e}")
        return None


def consume_approval_token(token: str,
                            response: str,
                            responded_via: str,
                            responded_by: str) -> bool:
    """
    Atomic first-wins transition: PENDING → RESPONDED.
    Uses a DynamoDB conditional write — only succeeds if status is still PENDING.
    Returns True if this caller won the race; False if already consumed.

    response      : 'approve' | 'reject'
    responded_via : 'email' | 'whatsapp' | 'chat'
    responded_by  : verified identity (email address or phone number)
    """
    now = datetime.utcnow().isoformat()
    try:
        TABLE_APPROVAL_TOKEN.update_item(
            Key={'token': token},
            UpdateExpression=(
                'SET #s=:responded, #r=:response, '
                'responded_at=:ts, responded_via=:via, responded_by_verified=:by'
            ),
            ConditionExpression='#s = :pending',
            ExpressionAttributeNames={
                '#s': 'status',
                '#r': 'response',
            },
            ExpressionAttributeValues={
                ':responded': 'RESPONDED',
                ':pending':   'PENDING',
                ':response':  response,
                ':ts':        now,
                ':via':       responded_via,
                ':by':        responded_by,
            },
        )
        return True
    except ClientError as e:
        if e.response['Error']['Code'] == 'ConditionalCheckFailedException':
            return False   # Already consumed — normal race condition
        print(f"consume_approval_token error: {e}")
        return False


def get_pending_tokens_by_session(session_id: str) -> list:
    """Returns all PENDING tokens for a given session (for admin / remind use)."""
    try:
        resp = TABLE_APPROVAL_TOKEN.scan(
            FilterExpression='session_id = :s AND #st = :p',
            ExpressionAttributeNames={'#st': 'status'},
            ExpressionAttributeValues={':s': session_id, ':p': 'PENDING'},
        )
        return resp.get('Items', [])
    except Exception as e:
        print(f"get_pending_tokens_by_session error: {e}")
        return []


def expire_token(token: str) -> bool:
    """
    Manually expires a PENDING token (admin cancel / timeout enforcement).
    Returns True if token was PENDING and is now EXPIRED; False otherwise.
    """
    try:
        TABLE_APPROVAL_TOKEN.update_item(
            Key={'token': token},
            UpdateExpression='SET #s=:expired',
            ConditionExpression='#s = :pending',
            ExpressionAttributeNames={'#s': 'status'},
            ExpressionAttributeValues={
                ':expired': 'EXPIRED',
                ':pending': 'PENDING',
            },
        )
        return True
    except ClientError as e:
        if e.response['Error']['Code'] == 'ConditionalCheckFailedException':
            return False   # Already consumed or expired — expected
        print(f"expire_token error: {e}")
        return False