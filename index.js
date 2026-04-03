// Unified OpenClaw observability plugin v11
// Key principle: extract/clone needed fields from event IMMEDIATELY,
// then discard the original event. Never pass event objects (or fields
// derived from them) to other functions that might hold references.
//
// v11: FULL CONTENT STORAGE — stores complete prompt/response/tool data
//      for Langfuse-style trace viewing. Storage is cheap; observability
//      without content is nearly useless.
//
// Schema: v2

import fs from 'fs/promises';
import { mkdirSync } from 'fs';
import path from 'path';
import { randomUUID } from 'crypto';

const CREATED_FROM = 'our-collector-plugin';

const state = {
  sessions: new Map(),
  toolSpans: new Map(),
  subagentSpans: new Map(),
  eventsPath: null,
  idSeq: 0,
  diagnosticUsage: new Map(),
  channelFilter: null,
};

function nextId(prefix) {
  return `${prefix}_${String(++state.idSeq).padStart(6, '0')}_${randomUUID().slice(0, 8)}`;
}

function asString(v) {
  return typeof v === 'string' ? v : v == null ? undefined : String(v);
}

function asNumber(v) {
  return typeof v === 'number' && Number.isFinite(v) ? v : undefined;
}

async function append(line) {
  if (!state.eventsPath) return;
  try {
    await fs.appendFile(state.eventsPath, line + '\n', 'utf8');
  } catch (err) {
    console.error('[our-collector] write error:', err.message);
  }
}

function makeEvent(overrides) {
  return {
    schema_version: 'v2',
    event_id: nextId('evt'),
    idempotency_key: null,
    event_time: new Date().toISOString(),
    ingest_time: new Date().toISOString(),
    tenant_id: 'default',
    project_id: 'agent-observability-dashboard',
    env: process.env.AOD_ENV || 'dev',
    platform: 'openclaw',
    run_id: null,
    task_id: null,
    session_key: null,
    trace_id: null,
    span_id: null,
    parent_span_id: null,
    agent: null,
    stage: 'DOING',
    status: 'running',
    action: null,
    tool: null,
    timing: null,
    usage: null,
    decision: null,
    quality_signals: null,
    evidence: [],
    tags: [CREATED_FROM],
    meta: { created_from: CREATED_FROM },
    ...overrides,
  };
}

function emit(ev) {
  append(JSON.stringify(ev)).catch(() => {});
}

// ---- helpers ----

function parseChannelId(sessionKey = '') {
  const parts = String(sessionKey).split(':');
  const channelIdx = parts.indexOf('channel');
  if (channelIdx >= 0 && parts[channelIdx + 1]) return parts[channelIdx + 1];
  return null;
}

function shouldMonitor(sessionKey) {
  if (!state.channelFilter) return true;
  const channelId = parseChannelId(sessionKey);
  if (!channelId) return true;
  return state.channelFilter.has(channelId);
}

function loadChannelFilter() {
  const envVal = process.env.AOD_CHANNELS;
  if (!envVal) { state.channelFilter = null; return; }
  const ids = envVal.split(',').map(s => s.trim()).filter(Boolean);
  state.channelFilter = ids.length === 0 ? null : new Set(ids);
}

const RATE_TABLE = {
  'minimax2.7':   { p: 0.1,  c: 0.3  },
  'minimax-m2.7': { p: 0.1,  c: 0.3  },
  'MiniMax-M2.7': { p: 0.1,  c: 0.3  },
  'gpt-4o':       { p: 2.5,  c: 10   },
  'gpt-4o-mini':  { p: 0.15, c: 0.6  },
  'default':      { p: 1.0,  c: 5.0  },
};

function estimateCost(model, inputTokens, outputTokens) {
  const key = Object.keys(RATE_TABLE).find(k => model && model.toLowerCase().includes(k.toLowerCase())) || 'default';
  const { p, c } = RATE_TABLE[key];
  return Math.round((inputTokens / 1_000_000) * p + (outputTokens / 1_000_000) * c, 8);
}

function mapUsage(usage) {
  if (!usage) return null;
  const input = asNumber(usage.input) ?? asNumber(usage.promptTokens) ?? asNumber(usage.inputTokens) ?? 0;
  const output = asNumber(usage.output) ?? asNumber(usage.completion_tokens) ?? 0;
  const total = asNumber(usage.total) ?? (input + output);
  return { input, output, total };
}

function safeStr(value, maxLen) {
  const s = asString(value);
  if (!s) return undefined;
  return maxLen ? String(s).slice(0, maxLen) : String(s);
}

function safeNum(value) {
  return asNumber(value);
}

// Clone messages array as plain objects with role + content.
// v11: stores FULL content for trace viewing.
function cloneMessages(messages, limit) {
  if (!Array.isArray(messages)) return undefined;
  const recent = messages.slice(-limit);
  return recent.map(m => {
    if (!m || typeof m !== 'object') return { role: undefined, content: '' };
    const role = asString(m.role);
    let content = '';
    const c = m.content;
    if (typeof c === 'string') {
      content = c;
    } else if (Array.isArray(c)) {
      content = c
        .filter(b => b && (b.type === 'text' || b.type === 'text_delta' || b.type === 'output_text'))
        .map(b => typeof b.text === 'string' ? b.text : (b.delta || ''))
        .join('');
    } else if (typeof c === 'object' && c !== null) {
      content = String(c.text || c.content || '');
    }
    return { role, content };
  });
}

function truncate(val, maxLen) {
  if (val == null) return null;
  const s = typeof val === 'string' ? val : JSON.stringify(val);
  return s.length > maxLen ? s.slice(0, maxLen) + '…[truncated]' : s;
}

function extractToolParams(params) {
  if (!params || typeof params !== 'object') return undefined;
  try {
    return JSON.parse(JSON.stringify(params));
  } catch {
    return undefined;
  }
}

function getOrCreateSession(sk) {
  if (!state.sessions.has(sk)) {
    const traceId = `tr_${sk}`;
    state.sessions.set(sk, {
      trace_id: traceId,
      startedAt: Date.now(),
      model: null,
      provider: null,
      usage: { input: 0, output: 0, total: 0 },
      tool_spans: new Map(),
      pending_llm_spans: [],
      agent_span_id: null,  // dedicated span for before_agent_start
    });
  }
  return state.sessions.get(sk);
}

function accumulateDiagnosticUsage(sk, diagUsage) {
  if (!diagUsage) return;
  const u = mapUsage(diagUsage);
  if (!u) return;
  let sessDiag = state.diagnosticUsage.get(sk);
  if (!sessDiag) { sessDiag = { input: 0, output: 0, total: 0, costUsd: 0 }; state.diagnosticUsage.set(sk, sessDiag); }
  sessDiag.input += u.input;
  sessDiag.output += u.output;
  sessDiag.total += u.total;
  if (diagUsage.costUsd) sessDiag.costUsd += diagUsage.costUsd;
}

// ---- hook handlers ----

// onBeforeAgentStart — fires once at start of agent run
function onBeforeAgentStart(event, ctx = {}) {
  const sk = asString(ctx?.sessionKey);
  if (!sk) return;
  const model = asString(ctx?.model) || null;
  const provider = asString(ctx?.provider) || null;
  const agentId = asString(ctx?.agentId) || null;
  const trigger = asString(ctx?.trigger) || undefined;
  const channelId = asString(ctx?.messageProvider) || undefined;
  const messagesCount = safeNum(event?.messages?.length);
  const imagesCount = safeNum(event?.imagesCount);
  const systemPrompt = event?.systemPrompt;
  // event.messages may be empty/undefined for pre-session phase; cloneMessages handles that
  const messages = cloneMessages(event?.messages, 20);

  const session = getOrCreateSession(sk);
  session.startedAt = Date.now();
  if (model) session.model = model;
  if (provider) session.provider = provider;

  const spanId = nextId('sp_llm');
  session.agent_span_id = spanId;  // dedicated, not mixed with pending_llm_spans

  emit(makeEvent({
    event_type: 'span.started',
    session_key: sk,
    trace_id: session.trace_id,
    span_id: spanId,
    parent_span_id: null,
    status: 'running',
    action: 'before_agent_start',
    usage: { model: model || null, provider: provider || null, prompt_tokens: 0, completion_tokens: 0, total_tokens: 0, estimated_cost_usd: null, cost_type: 'unknown', billing_source: CREATED_FROM },
    agent: agentId ? { agent_id: agentId, agent_role: 'custom', agent_name: agentId } : null,
    meta: { created_from: CREATED_FROM, model, provider, messages_count: messagesCount, messages, system_prompt: systemPrompt ? truncate(systemPrompt, 3000) : null, system_prompt_len: systemPrompt ? String(systemPrompt).length : 0, images_count: imagesCount, trigger, channel_id: channelId, session_id: sk },
  }));
}

// onAgentEnd — fires once at end of agent run
function onAgentEnd(event, ctx = {}) {
  const sk = asString(ctx?.sessionKey);
  if (!sk) return;
  const session = state.sessions.get(sk);
  if (!session) return;

  const u = mapUsage(event?.usage);
  if (u && (u.input > 0 || u.output > 0)) {
    session.usage.input = u.input;
    session.usage.output = u.output;
    session.usage.total = u.total;
  }

  const model = session.model;
  const provider = session.provider;
  const pt = session.usage.input || 0;
  const ct = session.usage.output || 0;
  const tt = session.usage.total || (pt + ct);
  const estCost = estimateCost(model, pt, ct);

  // event.messages is the full conversation at end of turn
  const messages = cloneMessages(event?.messages, 20);
  const assistantTexts = event?.assistantTexts;
  const lastAssistant = event?.lastAssistant;

  // Close remaining tool spans
  for (const [key, spanId] of session.tool_spans) {
    emit(makeEvent({
      event_type: 'span.finished',
      session_key: sk, trace_id: session.trace_id, span_id: spanId,
      parent_span_id: session.pending_llm_spans.at(-1) || null,
      status: event?.error ? 'error' : 'ok', action: 'tool_call',
      timing: { latency_ms: 0, queue_ms: 0, retry_count: 0 },
      quality_signals: { first_pass: !event?.error, rework: !!event?.error, error_code: event?.error ? 'CLEANUP' : null, error_message: event?.error ? String(event.error).slice(0, 200) : null },
    }));
  }
  session.tool_spans.clear();

  // Close ONLY the before_agent_start span (stored in agent_span_id).
  // Inner llm_input spans are closed by llm_output events.
  // pending_llm_spans may still have orphaned entries if llm_output wasn't
  // fired — those are silently discarded rather than emitted as duplicate roots.
  if (session.agent_span_id) {
    emit(makeEvent({
      event_type: 'span.finished',
      session_key: sk, trace_id: session.trace_id, span_id: session.agent_span_id,
      parent_span_id: null,
      status: event?.error ? 'error' : 'ok', action: 'agent_end',
      usage: { model, provider, prompt_tokens: pt, completion_tokens: ct, total_tokens: tt, estimated_cost_usd: estCost, cost_type: 'estimated', billing_source: CREATED_FROM },
      agent: ctx?.agentId ? { agent_id: asString(ctx.agentId), agent_role: 'custom', agent_name: asString(ctx.agentId) } : null,
      meta: { created_from: CREATED_FROM, model, provider, assistant_texts: Array.isArray(assistantTexts) ? assistantTexts.map(a => truncate(a, 2000)) : null, last_assistant: lastAssistant ? truncate(String(lastAssistant), 4000) : null, messages, success: event?.success !== false, error: event?.error ? String(event.error).slice(0, 500) : undefined },
      timing: event?.durationMs ? { latency_ms: event.durationMs, queue_ms: 0, retry_count: 0 } : null,
    }));
  }

  emit(makeEvent({
    event_type: 'run.finished',
    session_key: sk, trace_id: session.trace_id, span_id: null, parent_span_id: null,
    stage: 'DONE',
    status: event?.error ? 'error' : 'ok',
    usage: session.usage.total ? { model, provider, prompt_tokens: pt, completion_tokens: ct, total_tokens: tt, estimated_cost_usd: estCost, cost_type: 'estimated', billing_source: CREATED_FROM } : null,
    quality_signals: { first_pass: !event?.error && (event?.success !== false), rework: !!event?.error, error_code: event?.error ? String(event.error).slice(0, 100) : null, error_message: event?.error ? String(event.error).slice(0, 200) : null },
  }));

  state.sessions.delete(sk);
}

// onLlmInput — fires right before LLM call, has the complete prompt + history
// v11: stores full historyMessages and systemPrompt
function onLlmInput(event, ctx = {}) {
  const sk = asString(ctx?.sessionKey);
  if (!sk) return;

  const session = getOrCreateSession(sk);
  session.startedAt = Date.now();

  const model = asString(event?.model);
  const provider = asString(event?.provider);
  const u = mapUsage(event?.usage);
  const imagesCount = asNumber(event?.imagesCount);
  const trigger = asString(ctx?.trigger) || asString(ctx?.messageTrigger);
  const channelId = asString(ctx?.channelId) || asString(ctx?.messageProvider);
  const agentId = asString(ctx?.agentId);

  session.model = model;
  session.provider = provider;
  if (u?.input) session.usage.input = u.input;

  const spanId = nextId('sp_llm');
  session.pending_llm_spans.push(spanId);

  // Close any open tool spans
  for (const [key, spanId2] of session.tool_spans) {
    emit(makeEvent({ event_type: 'span.finished', session_key: sk, trace_id: session.trace_id, span_id: spanId2, parent_span_id: null, status: 'ok', action: 'tool_call', timing: { latency_ms: 0, queue_ms: 0, retry_count: 0 } }));
  }
  session.tool_spans.clear();

  // v11: store full historyMessages and systemPrompt
  const historyMessages = cloneMessages(event?.historyMessages, 20);
  const systemPrompt = event?.systemPrompt;

  emit(makeEvent({
    event_type: 'span.started',
    session_key: sk, trace_id: session.trace_id, span_id: spanId, parent_span_id: null,
    status: 'running', action: 'llm_input',
    usage: { model, provider, prompt_tokens: session.usage.input, completion_tokens: 0, total_tokens: session.usage.input, estimated_cost_usd: null, cost_type: 'unknown', billing_source: CREATED_FROM },
    agent: agentId ? { agent_id: agentId, agent_role: 'custom', agent_name: agentId } : null,
    meta: { created_from: CREATED_FROM, model, provider, history_messages: historyMessages, history_messages_count: event?.historyMessages?.length || 0, system_prompt: systemPrompt ? truncate(systemPrompt, 3000) : null, system_prompt_len: systemPrompt ? String(systemPrompt).length : 0, images_count: imagesCount, prompt_preview: event?.prompt ? truncate(event.prompt, 200) : null, trigger, channel_id: channelId, session_id: sk },
  }));
}

// onLlmOutput — fires after LLM returns, has the complete assistant response
// v11: stores full assistantTexts and lastAssistant
function onLlmOutput(event, ctx = {}) {
  const sk = asString(ctx?.sessionKey);
  if (!sk) return;
  const session = state.sessions.get(sk);
  if (!session || session.pending_llm_spans.length === 0) return;

  const spanId = session.pending_llm_spans.pop();

  const model = asString(event?.model) || session.model;
  const provider = asString(event?.provider) || session.provider;
  session.model = model;
  session.provider = provider;

  const u = mapUsage(event?.usage);
  if (u) { session.usage.input = u.input; session.usage.output = u.output; session.usage.total = u.total; }

  const pt = session.usage.input || 0;
  const ct = session.usage.output || 0;
  const tt = session.usage.total || (pt + ct);
  const estCost = estimateCost(model, pt, ct);

  const assistantTexts = event?.assistantTexts;
  const lastAssistant = event?.lastAssistant;
  const trigger = asString(ctx?.trigger) || asString(ctx?.messageTrigger);
  const channelId = asString(ctx?.channelId) || asString(ctx?.messageProvider);
  const agentId = asString(ctx?.agentId);

  emit(makeEvent({
    event_type: 'span.finished',
    session_key: sk, trace_id: session.trace_id, span_id: spanId, parent_span_id: null,
    status: 'ok', action: 'llm_output',
    usage: { model, provider, prompt_tokens: pt, completion_tokens: ct, total_tokens: tt, estimated_cost_usd: estCost, cost_type: 'unknown', billing_source: CREATED_FROM },
    agent: agentId ? { agent_id: agentId, agent_role: 'custom', agent_name: agentId } : null,
    meta: { created_from: CREATED_FROM, model, provider, assistant_texts: Array.isArray(assistantTexts) ? assistantTexts.map(a => truncate(a, 2000)) : null, last_assistant: lastAssistant ? truncate(String(lastAssistant), 4000) : null, trigger, channel_id: channelId },
  }));
}

// ---- tool call handlers ----

function onBeforeToolCall(event, ctx = {}) {
  const sk = asString(ctx?.sessionKey);
  if (!sk) return;
  const session = state.sessions.get(sk);
  if (!session) return;

  const toolCallId = asString(event?.toolCallId) || asString(event?.tool_call_id) || nextId('tk');
  const spanId = nextId('sp_tool');
  state.toolSpans.set(toolCallId, { sk, span_id: spanId });
  session.tool_spans.set(toolCallId, spanId);
  const params = extractToolParams(event?.params);

  emit(makeEvent({
    event_type: 'span.started',
    session_key: sk, trace_id: session.trace_id, span_id: spanId,
    parent_span_id: session.pending_llm_spans.at(-1) || null,
    status: 'running', action: 'tool_call',
    tool: { name: asString(event?.toolName), call_id: toolCallId, status: 'running', params },
    timing: { latency_ms: 0, queue_ms: 0, retry_count: 0 },
    agent: ctx?.agentId ? { agent_id: asString(ctx.agentId), agent_role: 'custom', agent_name: asString(ctx.agentId) } : null,
    meta: { created_from: CREATED_FROM, tool_name: asString(event?.toolName), tool_call_id: toolCallId, agent_id: asString(ctx?.agentId), channel_id: asString(ctx?.channelId) || asString(ctx?.messageProvider), trigger: asString(ctx?.trigger) || asString(ctx?.messageTrigger) },
  }));
}

function onAfterToolCall(event, ctx = {}) {
  const toolCallId = asString(event?.toolCallId) || asString(event?.tool_call_id);
  const sk = asString(ctx?.sessionKey);

  let info = toolCallId ? state.toolSpans.get(toolCallId) : null;
  let sessionKey = sk;
  let spanId = info?.span_id;

  if (!sessionKey && !info) {
    for (const [ssk, sess] of state.sessions) {
      if (sess.tool_spans.has(toolCallId)) { sessionKey = ssk; spanId = sess.tool_spans.get(toolCallId); break; }
    }
  }

  if (!spanId) return;

  const session = sessionKey ? state.sessions.get(sessionKey) : null;
  const isError = !!event?.error;
  const result = event?.result;
  const durationMs = asNumber(event?.durationMs);

  if (info) state.toolSpans.delete(toolCallId);
  if (session && toolCallId) session.tool_spans.delete(toolCallId);

  const params = extractToolParams(event?.params);
  const toolResult = truncate(result, 2000);

  emit(makeEvent({
    event_type: 'span.finished',
    session_key: sessionKey, trace_id: session?.trace_id || `tr_${sessionKey}`, span_id: spanId,
    parent_span_id: session?.pending_llm_spans.at(-1) || null,
    status: isError ? 'error' : 'ok', action: 'tool_call',
    tool: { name: asString(event?.toolName), call_id: toolCallId, status: isError ? 'error' : 'ok', params, result: toolResult },
    timing: { latency_ms: durationMs || 0, queue_ms: 0, retry_count: 0 },
    quality_signals: { first_pass: !isError, rework: !!isError, error_code: isError ? String(event.error).slice(0, 100) : null, error_message: isError ? String(event.error).slice(0, 200) : null },
    meta: { created_from: CREATED_FROM, tool_name: asString(event?.toolName), tool_call_id: toolCallId, duration_ms: durationMs, error: isError ? String(event.error).slice(0, 200) : undefined, agent_id: asString(ctx?.agentId), channel_id: asString(ctx?.channelId) || asString(ctx?.messageProvider) },
  }));
}

function onSubagentSpawning(event, ctx = {}) {
  const sk = asString(ctx?.sessionKey);
  if (!sk) return;
  const session = getOrCreateSession(sk);
  const spanId = nextId('sp_sub');
  state.subagentSpans.set(sk, spanId);

  emit(makeEvent({
    event_type: 'span.started', session_key: sk, trace_id: session.trace_id, span_id: spanId,
    parent_span_id: session.pending_llm_spans.at(-1) || null,
    status: 'running', action: 'subagent_spawn',
    meta: { created_from: CREATED_FROM, event_source: 'subagent_spawning', agent_id: asString(ctx?.agentId), subagent_id: asString(event?.subagentId), target: asString(event?.target) },
  }));
}

function onSubagentEnded(event, ctx = {}) {
  const sk = asString(ctx?.sessionKey);
  if (!sk) return;
  const session = state.sessions.get(sk);
  if (!session) return;
  const spanId = state.subagentSpans.get(sk);

  emit(makeEvent({
    event_type: 'span.finished', session_key: sk, trace_id: session.trace_id, span_id: spanId || null,
    parent_span_id: session.pending_llm_spans.at(-1) || null,
    status: event?.error ? 'error' : 'ok', action: 'subagent_ended',
    quality_signals: { first_pass: !event?.error, rework: !!event?.error, error_code: event?.error ? String(event.error).slice(0, 100) : null, error_message: event?.error ? String(event.error).slice(0, 200) : null },
    meta: { created_from: CREATED_FROM, event_source: 'subagent_ended', agent_id: asString(ctx?.agentId), subagent_id: asString(event?.subagentId) },
  }));

  state.subagentSpans.delete(sk);
}

// ---- plugin entry ----

function register(api) {
  state.eventsPath = process.env.AOD_EVENTS_PATH || '/root/.openclaw/workspace/projects/agent-observability-dashboard/artifacts/events-collector.jsonl';
  loadChannelFilter();
  const eventsDir = path.dirname(state.eventsPath);
  try { mkdirSync(eventsDir, { recursive: true }); } catch (err) { console.error('[our-collector] mkdir error:', err.message); }

  const getSk = (ctx) => asString(ctx?.sessionKey);

  api.on('before_agent_start', (event, ctx) => {
    const sk = getSk(ctx);
    if (!shouldMonitor(sk)) return;
    try { onBeforeAgentStart(event, ctx || {}); } catch (e) { console.error('[our-collector] before_agent_start err:', e.message); }
  });

  api.on('agent_end', (event, ctx) => {
    const sk = getSk(ctx);
    if (!shouldMonitor(sk)) return;
    try { onAgentEnd(event, ctx || {}); } catch (e) { console.error('[our-collector] agent_end err:', e.message); }
  });

  api.on('llm_input', (event, ctx) => {
    const sk = getSk(ctx);
    if (!shouldMonitor(sk)) return;
    try { onLlmInput(event, ctx || {}); } catch (e) { console.error('[our-collector] llm_input err:', e.message); }
  });

  api.on('llm_output', (event, ctx) => {
    const sk = getSk(ctx);
    if (!shouldMonitor(sk)) return;
    try { onLlmOutput(event, ctx || {}); } catch (e) { console.error('[our-collector] llm_output err:', e.message); }
  });

  api.on('before_tool_call', (event, ctx) => {
    const sk = getSk(ctx);
    if (!shouldMonitor(sk)) return;
    try { onBeforeToolCall(event, ctx || {}); } catch (e) { console.error('[our-collector] before_tool_call err:', e.message); }
  });

  api.on('after_tool_call', (event, ctx) => {
    const sk = getSk(ctx);
    if (!shouldMonitor(sk)) return;
    try { onAfterToolCall(event, ctx || {}); } catch (e) { console.error('[our-collector] after_tool_call err:', e.message); }
  });

  api.on('subagent_spawning', (event, ctx) => {
    const sk = getSk(ctx);
    if (!shouldMonitor(sk)) return;
    try { onSubagentSpawning(event, ctx || {}); } catch (e) { console.error('[our-collector] subagent_spawning err:', e.message); }
  });

  api.on('subagent_ended', (event, ctx) => {
    const sk = getSk(ctx);
    if (!shouldMonitor(sk)) return;
    try { onSubagentEnded(event, ctx || {}); } catch (e) { console.error('[our-collector] subagent_ended err:', e.message); }
  });

  console.log('[our-collector] plugin registered (v11 — full content storage)');
}

export { register };
