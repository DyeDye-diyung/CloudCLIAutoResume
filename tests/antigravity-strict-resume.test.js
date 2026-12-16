// Copy beside the fork ACP runtime tests in an isolated, patched fork app.
import assert from 'node:assert/strict';
import { EventEmitter } from 'node:events';
import fs from 'node:fs';
import { createRequire } from 'node:module';
import os from 'node:os';
import path from 'node:path';
import test from 'node:test';
import Database from 'better-sqlite3';
import { closeConnection, initializeDatabase, sessionsDb } from '../../database/index.js';
import { handleChatConnection } from '../../websocket/services/chat-websocket.service.js';
import { chatRunRegistry } from '../../websocket/services/chat-run-registry.service.js';
import { connectedClients } from '../../websocket/services/websocket-state.service.js';
import {
    AntigravityRuntimeProvider,
    closeAntigravityAcpSessions,
    readAntigravityRecentTurnProvenance,
    readAntigravityTurnProvenance,
    recordAntigravityTurnProvenance,
    revokeAntigravityUnrestrictedProvenance,
} from '../list/antigravity/antigravity-runtime.provider.js';

const fixture = fs.mkdtempSync(path.join(os.tmpdir(), 'strict-resume-fixture-'));
const nativeId = '11111111-1111-1111-1111-111111111111';
const nativeModel = 'gemini-4-neon-high';
const requestId = 'a'.repeat(32);
const appId = 'strict-test';
const workspace = path.join(fixture, 'project');
const settings = { model: 'gemini-4-neon', effort: 'high', permissionMode: 'acceptEdits' };
const strict = { requestId, nativeId, projectPath: workspace, nativeStep: 17, nativeModel };
const message = 'Isolated strict test [CloudCLIAutoResume:' + requestId + ']';
const calls = path.join(fixture, 'calls.jsonl');
fs.mkdirSync(workspace);
fs.mkdirSync(path.join(fixture, 'conversations', nativeId), { recursive: true });
process.env.CLOUDCLI_ANTIGRAVITY_PATH = path.join(fixture, 'agy');
process.env.CLOUDCLI_ANTIGRAVITY_DATA_DIR = fixture;
process.env.CLOUDCLI_ANTIGRAVITY_REQUIRE_SANDBOX = '1';
process.env.DATABASE_PATH = path.join(fixture, 'auth.db');
process.env.STRICT_TEST_CALLS = calls;
process.env.STRICT_TEST_NATIVE = nativeId;
const sqliteModulePath = createRequire(import.meta.url).resolve('better-sqlite3');
fs.writeFileSync(process.env.CLOUDCLI_ANTIGRAVITY_PATH, `#!/usr/bin/env node
const fs = require('node:fs');
const readline = require('node:readline');
const SQLITE_MODULE = ${JSON.stringify(sqliteModulePath)};
if (process.argv.includes('--version')) {
  console.log('1.5.25');
  process.exit(0);
}
readline.createInterface({input: process.stdin}).on('line', line => {
  const frame = JSON.parse(line);
  if (frame.id === undefined) return;
  const {id, method, params} = frame;
  fs.appendFileSync(process.env.STRICT_TEST_CALLS, JSON.stringify({
    method, model:params?.modelId, mode:params?.modeId, argv:process.argv.slice(2),
  }) + '\\n');
  let result = {};
  let error;
  if (method === 'initialize') result = {protocolVersion:1};
  if (method === 'session/load') result = {
    sessionId:process.env.STRICT_TEST_NATIVE,
    modes:{availableModes:[{id:'accept-edits'}, {id:'default'}, {id:'plan'}]},
    models:{currentModelId:'other-model', availableModels:[{modelId:'gemini-4-neon-high'}]},
  };
  if (method === 'session/set_model' && process.env.STRICT_TEST_REJECT === 'model') error = {code:-32000,message:'mock model rejected'};
  if (method === 'session/set_mode' && process.env.STRICT_TEST_REJECT === 'mode') error = {code:-32000,message:'mock mode rejected'};
  if (method === 'session/prompt') {
    if (process.env.STRICT_TEST_NEXT_STEP) {
      const Database = require(SQLITE_MODULE);
      const path = require('node:path');
      const db = new Database(path.join(process.env.CLOUDCLI_ANTIGRAVITY_DATA_DIR, 'conversation_summaries.db'));
      db.prepare('UPDATE conversation_summaries SET last_user_input_step_index = ? WHERE conversation_id = ?')
        .run(Number(process.env.STRICT_TEST_NEXT_STEP), process.env.STRICT_TEST_NATIVE);
      db.close();
    }
    if (process.env.STRICT_TEST_CONTROL_FILE && fs.existsSync(process.env.STRICT_TEST_CONTROL_FILE)) {
      const ctl = JSON.parse(fs.readFileSync(process.env.STRICT_TEST_CONTROL_FILE, 'utf8'));
      const Database = require(SQLITE_MODULE);
      const path = require('node:path');
      if (ctl.summaryStep !== undefined) {
        const sdb = new Database(path.join(process.env.CLOUDCLI_ANTIGRAVITY_DATA_DIR, 'conversation_summaries.db'));
        sdb.prepare('UPDATE conversation_summaries SET last_user_input_step_index = ? WHERE conversation_id = ?')
          .run(Number(ctl.summaryStep), process.env.STRICT_TEST_NATIVE);
        sdb.close();
      }
      if (ctl.convDb && ctl.userStep !== undefined) {
        const cdb = new Database(ctl.convDb);
        cdb.exec('CREATE TABLE IF NOT EXISTS steps (idx INTEGER PRIMARY KEY, step_type INTEGER NOT NULL, status INTEGER NOT NULL, step_payload BLOB NOT NULL, step_format INTEGER NOT NULL DEFAULT 0)');
        const uStep = Number(ctl.userStep);
        cdb.prepare('INSERT OR REPLACE INTO steps(idx, step_type, status, step_payload, step_format) VALUES (?, 14, 3, ?, 0)')
          .run(uStep, Buffer.from([0x08, 14]));
        if (ctl.errorPayloadHex) {
          cdb.prepare('INSERT OR REPLACE INTO steps(idx, step_type, status, step_payload, step_format) VALUES (?, 17, 5, ?, 0)')
            .run(uStep + 1, Buffer.from(ctl.errorPayloadHex, 'hex'));
        }
        cdb.close();
      }
      if (ctl.promptError) {
        error = { code: -32603, message: ctl.promptError };
      }
    }
    if (process.env.STRICT_TEST_TRANSCRIPT_FILE && process.env.STRICT_TEST_TRANSCRIPT_STEP !== undefined) {
      const filler = JSON.stringify({ type: 'TOOL_CALL', step_index: 1, summary: '中文多字节边界测试'.repeat(600) }) + '\\n';
      fs.writeFileSync(
        process.env.STRICT_TEST_TRANSCRIPT_FILE,
        JSON.stringify({ type: 'USER_INPUT', step_index: Number(process.env.STRICT_TEST_TRANSCRIPT_STEP), content: '首轮无限制任务' }) + '\\n'
        + filler.repeat(16),
      );
    }
    result = {stopReason:'end_turn'};
  }
  console.log(JSON.stringify({jsonrpc:'2.0', id, ...(error ? {error} : {result})}));
});
`, { mode: 0o700 });

const summary = new Database(path.join(fixture, 'conversation_summaries.db'));
summary.exec('CREATE TABLE conversation_summaries(conversation_id, workspace_uris, last_user_input_step_index, not_fully_idle, killed, app_data_dir)');
summary.prepare('INSERT INTO conversation_summaries VALUES(?, ?, 17, 0, 0, ?)').run(nativeId, workspace, 'antigravity-cli');
const runtime = new AntigravityRuntimeProvider();
const context = {
    resolveProviderSessionId: () => nativeId,
    getProviderModels: async () => ({ OPTIONS: [], DEFAULT: nativeModel }),
    normalizeMessage: () => [],
};
const writer = { send() {}, setSessionId() {} };
const rpcCalls = () => fs.readFileSync(calls, 'utf8').trim().split('\n').filter(Boolean).map(JSON.parse);

test('exact settings acknowledged before prompt, with stale head and refused RPCs stopped', async () => {
    const scenarios = [
        { step: 17, reject: '', prompt: true },
        { step: 18, reject: '', error: /native head changed/ },
        { step: 17, reject: 'model', error: /mock model rejected/ },
        { step: 17, reject: 'mode', error: /mock mode rejected/ },
    ];
    for (const scenario of scenarios) {
        await closeAntigravityAcpSessions();
        fs.writeFileSync(calls, '');
        process.env.STRICT_TEST_REJECT = scenario.reject;
        const promise = runtime.run(message, { ...settings, sessionId: appId, cwd: workspace,
            strictAntigravityResume: { ...strict, nativeStep: scenario.step } }, writer, context);
        if (scenario.prompt) {
            assert.equal((await promise).success, true);
            const frames = rpcCalls();
            assert.deepEqual(frames.filter(frame => frame.method.startsWith('session/set_')).map(({ method, model, mode }) => ({ method, model, mode })), [
                { method: 'session/set_mode', mode: 'accept-edits', model: undefined },
                { method: 'session/set_model', model: nativeModel, mode: undefined },
            ]);
            assert.ok(frames[0].argv.includes('--sandbox'));
            assert.ok(!frames[0].argv.includes('--dangerously-skip-permissions'));
            assert.equal(frames.at(-1).method, 'session/prompt');
        }
        else {
            await assert.rejects(promise, scenario.error);
            assert.ok(!rpcCalls().some(frame => frame.method === 'session/prompt'));
        }
    }
});

test('fork receipt names the reserved run and checks restored settings', async () => {
    await initializeDatabase();
    sessionsDb.createAppSession(appId, 'antigravity', workspace);
    sessionsDb.assignProviderSessionId(appId, nativeId);
    sessionsDb.setSessionModel(appId, settings.model);
    sessionsDb.setSessionEffort(appId, settings.effort);
    sessionsDb.setSessionPermissionMode(appId, settings.permissionMode);
    const socket = new EventEmitter();
    socket.readyState = 1;
    const frames = [];
    socket.send = frame => frames.push(JSON.parse(frame));
    const starts = [];
    handleChatConnection(socket, {user:{id:1}}, { runtime:{
        hasRuntime: () => true, isBackgroundWorkPending: () => false,
        run: (_provider, _text, options) => { starts.push(options); },
    } });
    const payload = {type:'chat.send', sessionId:appId, content:message, options:settings, strictAntigravityResume:strict};
    // Await the real gateway callback without treating a raw send as acceptance.
    const receive = frame => socket.listeners('message')[0](JSON.stringify(frame));
    await receive({ ...payload, options:{...settings, permissionMode:'bypassPermissions'} });
    assert.equal(frames[0].code, 'STRICT_RESUME_TARGET_CHANGED');
    assert.equal(starts.length, 0);
    await receive(payload);
    const accepted = frames.find(frame => frame.kind === 'strict_resume_accepted');
    assert.equal(accepted.requestId, requestId);
    assert.equal(accepted.nativeId, nativeId);
    assert.equal(typeof accepted.runId, 'string');
    assert.equal(starts.length, 1);
    assert.equal(starts[0].cwd, workspace);
    assert.deepEqual(starts[0].strictAntigravityResume, strict);
    socket.emit('close');
});

test('strict bypassPermissions resume requires unrevoked server provenance and blocks non-interactive or fake escalation', async () => {
    await closeAntigravityAcpSessions();
    fs.writeFileSync(calls, '');
    process.env.STRICT_TEST_REJECT = '';

    // 1. Non-interactive / detached call without strict provenance cannot launch unrestricted ACP.
    await assert.rejects(
        runtime.run('non-interactive attempt', {
            ...settings, permissionMode: 'bypassPermissions', sessionId: appId, cwd: workspace,
        }, writer, context),
        /bypass permissions is disabled/,
    );

    // 2. Fake UI escalation (session row set to bypassPermissions without bypass provenance) is rejected at both WS and runtime.
    sessionsDb.setSessionPermissionMode(appId, 'bypassPermissions');
    recordAntigravityTurnProvenance({
        sessionId: appId, nativeId, projectPath: workspace, nativeStep: 17,
        nativeModel, permissionMode: 'acceptEdits', skipPermissions: false,
    });
    const bypassStrict = { ...strict, permissionMode: 'bypassPermissions' };
    await assert.rejects(
        runtime.run(message, {
            ...settings, permissionMode: 'bypassPermissions', sessionId: appId, cwd: workspace,
            strictAntigravityResume: bypassStrict,
        }, writer, context),
        /provenance rejected/,
    );

    const socket = new EventEmitter();
    socket.readyState = 1;
    const frames = [];
    socket.send = frame => frames.push(JSON.parse(frame));
    const starts = [];
    handleChatConnection(socket, { user: { id: 1 } }, {
        runtime: {
            hasRuntime: () => true,
            isBackgroundWorkPending: () => false,
            run: (_provider, text, options) => runtime.run(text, options, { send() {}, setSessionId() {} }, context).then((res) => {
                starts.push({ options, res });
                return res;
            }),
        },
    });
    const receive = frame => socket.listeners('message')[0](JSON.stringify(frame));
    await receive({
        type: 'chat.send', sessionId: appId, content: message,
        options: { ...settings, permissionMode: 'bypassPermissions' },
        strictAntigravityResume: bypassStrict,
    });
    assert.equal(frames.at(-1).code, 'STRICT_RESUME_TARGET_CHANGED');
    assert.equal(starts.length, 0);

    // 3. Genuine interactive bypassPermissions turn records provenance; strict resume then launches --dangerously-skip-permissions.
    const liveConn = {};
    connectedClients.add(liveConn);
    try {
        summary.prepare('UPDATE conversation_summaries SET last_user_input_step_index = 16 WHERE conversation_id = ?').run(nativeId);
        process.env.STRICT_TEST_NEXT_STEP = '17';
        const interactiveWriter = {
            options: { connection: liveConn },
            send() {},
            setSessionId() {},
        };
        try {
            const interactiveRes = await runtime.run('interactive turn', {
                ...settings, permissionMode: 'bypassPermissions', sessionId: appId, cwd: workspace,
            }, interactiveWriter, context);
            assert.equal(interactiveRes.success, true);
        }
        finally {
            delete process.env.STRICT_TEST_NEXT_STEP;
        }
    }
    finally {
        connectedClients.delete(liveConn);
    }

    const recorded = readAntigravityTurnProvenance(appId);
    assert.equal(recorded?.nativeStep, 17);
    assert.equal(recorded?.permissionMode, 'bypassPermissions');
    assert.equal(recorded?.skipPermissions, true);
    assert.equal(recorded?.unrestrictedRevoked, false);

    // Close resident process so strict resume proves cold spawn with --dangerously-skip-permissions WITHOUT interactive connection!
    await closeAntigravityAcpSessions();
    fs.writeFileSync(calls, '');
    frames.length = 0;
    await receive({
        type: 'chat.send', sessionId: appId, content: message,
        options: { ...settings, permissionMode: 'bypassPermissions' },
        strictAntigravityResume: bypassStrict,
    });
    const accepted = frames.find(frame => frame.kind === 'strict_resume_accepted');
    assert.ok(accepted, 'strict unrestricted resume accepted');
    for (let i = 0; i < 40 && starts.length === 0; i += 1) {
        await new Promise(r => setTimeout(r, 25));
    }
    assert.equal(starts.length, 1);
    const bypassRpc = rpcCalls();
    assert.ok(bypassRpc[0].argv.includes('--dangerously-skip-permissions'));
    assert.ok(!bypassRpc[0].argv.includes('--sandbox'));
    assert.ok(!bypassRpc.some(frame => frame.method === 'session/set_mode'));
    assert.ok(bypassRpc.some(frame => frame.method === 'session/set_model' && frame.model === nativeModel));
    assert.equal(bypassRpc.at(-1).method, 'session/prompt');

    // 4. Ordinary chat.send omitting options.permissionMode (defaults to 'default') automatically revokes
    // unrestricted provenance, and even toggling UI back to bypassPermissions blocks strict resume!
    frames.length = 0;
    await receive({
        type: 'chat.send', sessionId: appId, content: 'ordinary turn without permissionMode',
        options: { model: settings.model, effort: settings.effort },
    });
    for (let i = 0; i < 40 && starts.length < 2; i += 1) {
        await new Promise(r => setTimeout(r, 25));
    }
    assert.equal(readAntigravityTurnProvenance(appId)?.unrestrictedRevoked, true);
    assert.ok(readAntigravityRecentTurnProvenance(appId).length >= 1);
    sessionsDb.setSessionPermissionMode(appId, 'bypassPermissions');
    frames.length = 0;
    await receive({
        type: 'chat.send', sessionId: appId, content: message,
        options: { ...settings, permissionMode: 'bypassPermissions' },
        strictAntigravityResume: bypassStrict,
    });
    assert.equal(frames.at(-1).code, 'STRICT_RESUME_TARGET_CHANGED');
    revokeAntigravityUnrestrictedProvenance(appId);
    socket.emit('close');
});

test('first-turn step 0 with summary -1 and multi-chunk UTF-8 transcript records provenance and passes strict head verification', async () => {
    await closeAntigravityAcpSessions();
    fs.writeFileSync(calls, '');
    process.env.STRICT_TEST_REJECT = '';

    // Simulate agy 1.5.31 first-turn behavior: conversation_summaries.db holds -1 while transcript.jsonl holds USER_INPUT step 0.
    const transcriptDir = path.join(fixture, 'brain', nativeId, '.system_generated', 'logs');
    fs.mkdirSync(transcriptDir, { recursive: true });
    const transcriptPath = path.join(transcriptDir, 'transcript.jsonl');
    summary.prepare('UPDATE conversation_summaries SET last_user_input_step_index = -1, not_fully_idle = 0 WHERE conversation_id = ?').run(nativeId);
    fs.rmSync(transcriptPath, { force: true });

    const liveConn = {};
    connectedClients.add(liveConn);
    try {
        process.env.STRICT_TEST_TRANSCRIPT_FILE = transcriptPath;
        process.env.STRICT_TEST_TRANSCRIPT_STEP = '0';
        const interactiveWriter = {
            options: { connection: liveConn },
            send() {},
            setSessionId() {},
        };
        const firstTurn = await runtime.run('first turn', {
            ...settings, permissionMode: 'bypassPermissions', sessionId: 'step0-session', cwd: workspace,
        }, interactiveWriter, context);
        assert.equal(firstTurn.success, true);
    }
    finally {
        delete process.env.STRICT_TEST_TRANSCRIPT_FILE;
        delete process.env.STRICT_TEST_TRANSCRIPT_STEP;
        connectedClients.delete(liveConn);
    }

    const prov0 = readAntigravityTurnProvenance('step0-session');
    assert.equal(prov0?.nativeStep, 0);
    assert.equal(prov0?.permissionMode, 'bypassPermissions');
    assert.equal(prov0?.skipPermissions, true);

    // Cold strict resume at nativeStep 0 succeeds when summary DB is -1 and transcript has sole USER_INPUT step 0.
    await closeAntigravityAcpSessions();
    fs.writeFileSync(calls, '');
    const step0Strict = { ...strict, nativeStep: 0, permissionMode: 'bypassPermissions' };
    const resumed0 = await runtime.run(message, {
        ...settings, permissionMode: 'bypassPermissions', sessionId: 'step0-session', cwd: workspace,
        strictAntigravityResume: step0Strict,
    }, writer, context);
    assert.equal(resumed0.success, true);
    assert.ok(rpcCalls()[0].argv.includes('--dangerously-skip-permissions'));

    // If a second USER_INPUT already landed in transcript.jsonl while summary DB is still -1, strict resume at step 0 is rejected.
    await closeAntigravityAcpSessions();
    fs.appendFileSync(transcriptPath, JSON.stringify({ type: 'USER_INPUT', step_index: 25, content: 'next turn' }) + '\n');
    await assert.rejects(
        runtime.run(message, {
            ...settings, permissionMode: 'bypassPermissions', sessionId: 'step0-session', cwd: workspace,
            strictAntigravityResume: step0Strict,
        }, writer, context),
        /native head changed/,
    );

    fs.rmSync(transcriptPath, { force: true });
    summary.prepare('UPDATE conversation_summaries SET last_user_input_step_index = 17, not_fully_idle = 0 WHERE conversation_id = ?').run(nativeId);
});

function encodeVarint(num) {
    const out = [];
    let val = BigInt(num);
    while (val >= 0x80n) {
        out.push(Number((val & 0x7fn) | 0x80n));
        val >>= 7n;
    }
    out.push(Number(val));
    return Buffer.from(out);
}

function encodeBytesField(fieldNo, buf) {
    const data = Buffer.isBuffer(buf) ? buf : Buffer.from(buf, 'utf8');
    return Buffer.concat([encodeVarint((fieldNo << 3) | 2), encodeVarint(data.length), data]);
}

function encodeBoolField(fieldNo, flag) {
    return Buffer.concat([encodeVarint((fieldNo << 3) | 0), encodeVarint(flag ? 1 : 0)]);
}

function buildCortexErrorStep({
    userMessage = '',
    details = '',
    rpcReason = '',
    rpcReasons = [],
    includeRetryInfo = false,
    errorCode = 0,
    isBenign = false,
    showUser = true,
    showModel = false,
}) {
    const detParts = [];
    if (userMessage)
        detParts.push(encodeBytesField(1, userMessage));
    if (isBenign)
        detParts.push(encodeBoolField(4, true));
    if (details)
        detParts.push(encodeBytesField(5, details));
    if (errorCode > 0)
        detParts.push(Buffer.concat([encodeVarint((7 << 3) | 0), encodeVarint(errorCode)]));
    const reasons = rpcReasons.length > 0 ? rpcReasons : (rpcReason ? [rpcReason] : []);
    for (const reason of reasons) {
        detParts.push(encodeBytesField(10, JSON.stringify({
            '@type': 'type.googleapis.com/google.rpc.ErrorInfo',
            reason,
            domain: 'cloudcode-pa.googleapis.com',
        })));
    }
    if (includeRetryInfo) {
        detParts.push(encodeBytesField(10, JSON.stringify({
            '@type': 'type.googleapis.com/google.rpc.RetryInfo',
            retryDelay: '3600s',
        })));
    }
    const errMsg = Buffer.concat([
        encodeBytesField(3, Buffer.concat(detParts)),
        ...(showModel ? [encodeBoolField(4, true)] : []),
        ...(showUser ? [encodeBoolField(5, true)] : []),
    ]);
    return encodeBytesField(24, errMsg);
}

test('structured terminalCode and terminalNativeStep traverse ChatSessionWriter contract and expectedRunId WS replay', async () => {
    await closeAntigravityAcpSessions();
    chatRunRegistry.clearAll();
    const convDbPath = path.join(fixture, 'conversations', `${nativeId}.db`);
    const quotaAppId = 'quota-chain-app';
    sessionsDb.createAppSession(quotaAppId, 'antigravity', workspace);
    sessionsDb.assignProviderSessionId(quotaAppId, nativeId);
    sessionsDb.setSessionModel(quotaAppId, settings.model);
    sessionsDb.setSessionEffort(quotaAppId, settings.effort);
    sessionsDb.setSessionPermissionMode(quotaAppId, 'bypassPermissions');

    const cases = [
        {
            step: 30,
            promptErr: 'You have exhausted your quota on this model.',
            payload: buildCortexErrorStep({
                userMessage: 'You have exhausted your quota on this model.',
                rpcReason: 'QUOTA_EXHAUSTED',
                includeRetryInfo: true,
                errorCode: 429,
            }),
            expectedCode: 'antigravity_model_quota_exhausted',
        },
        {
            // Duplicate identical QUOTA_EXHAUSTED reasons remain valid.
            step: 32,
            promptErr: 'You have exhausted your quota on this model.',
            payload: buildCortexErrorStep({
                userMessage: 'You have exhausted your quota on this model.',
                rpcReasons: ['QUOTA_EXHAUSTED', 'QUOTA_EXHAUSTED'],
                details: 'RESOURCE_EXHAUSTED',
            }),
            expectedCode: 'antigravity_model_quota_exhausted',
        },
        {
            // Text-only quota message without structured machine code MUST NOT classify as quota!
            step: 34,
            promptErr: 'You have exhausted your quota on this model.',
            payload: buildCortexErrorStep({
                userMessage: 'You have exhausted your quota on this model.',
            }),
            expectedCode: undefined,
        },
        {
            // Text-only credits message without structured machine code MUST NOT classify as credits!
            step: 36,
            promptErr: 'Your AI credits balance is too low to continue.',
            payload: buildCortexErrorStep({
                userMessage: 'Your AI credits balance is too low to continue.',
            }),
            expectedCode: undefined,
        },
        {
            // Semantically consistent credits reasons classify as credits exhausted.
            step: 38,
            promptErr: 'Your AI credits balance is too low to continue.',
            payload: buildCortexErrorStep({
                userMessage: 'Your AI credits balance is too low to continue.',
                rpcReasons: ['INSUFFICIENT_G1_CREDITS_BALANCE', 'PREPAID_BALANCE_EXHAUSTED'],
            }),
            expectedCode: 'antigravity_credits_exhausted',
        },
        {
            // Conflicting reasons (forward order) MUST NOT classify as quota!
            step: 40,
            promptErr: 'You have exhausted your quota on this model.',
            payload: buildCortexErrorStep({
                userMessage: 'You have exhausted your quota on this model.',
                rpcReasons: ['QUOTA_EXHAUSTED', 'RATE_LIMIT_EXCEEDED'],
            }),
            expectedCode: undefined,
        },
        {
            // Conflicting reasons (reverse order) MUST produce the exact same rejection!
            step: 42,
            promptErr: 'You have exhausted your quota on this model.',
            payload: buildCortexErrorStep({
                userMessage: 'You have exhausted your quota on this model.',
                rpcReasons: ['RATE_LIMIT_EXCEEDED', 'QUOTA_EXHAUSTED'],
            }),
            expectedCode: undefined,
        },
        {
            // Conflicting quota vs credits reasons in either order MUST reject!
            step: 44,
            promptErr: 'You have exhausted your quota on this model.',
            payload: buildCortexErrorStep({
                userMessage: 'You have exhausted your quota on this model.',
                rpcReasons: ['QUOTA_EXHAUSTED', 'INSUFFICIENT_G1_CREDITS_BALANCE'],
            }),
            expectedCode: undefined,
        },
        {
            step: 46,
            promptErr: 'Our servers are experiencing high traffic right now, please try again in a minute.',
            payload: buildCortexErrorStep({
                userMessage: 'Our servers are experiencing high traffic right now, please try again in a minute.',
                rpcReason: 'RATE_LIMIT_EXCEEDED',
            }),
            expectedCode: undefined,
        },
        {
            step: 48,
            promptErr: 'Internal tool execution error',
            payload: buildCortexErrorStep({
                userMessage: 'Internal tool execution error',
            }),
            expectedCode: undefined,
        },
    ];

    const liveConn = { readyState: 1, sent: [], send(raw) { this.sent.push(JSON.parse(raw)); } };
    const controlFile = path.join(fixture, 'prompt-control.json');
    connectedClients.add(liveConn);
    try {
        process.env.STRICT_TEST_CONTROL_FILE = controlFile;
        for (const item of cases) {
            liveConn.sent.length = 0;
            summary.prepare('UPDATE conversation_summaries SET last_user_input_step_index = ? WHERE conversation_id = ?')
                .run(item.step - 1, nativeId);
            fs.writeFileSync(controlFile, JSON.stringify({
                convDb: convDbPath,
                summaryStep: item.step,
                userStep: item.step,
                errorPayloadHex: item.payload.toString('hex'),
                promptError: item.promptErr,
            }));

            const run = chatRunRegistry.startRun({
                appSessionId: quotaAppId,
                userId: 1,
                provider: 'antigravity',
                providerSessionId: nativeId,
                connection: liveConn,
            });
            assert.ok(run);
            await assert.rejects(
                runtime.run('trigger turn', {
                    ...settings, permissionMode: 'bypassPermissions', sessionId: quotaAppId, cwd: workspace,
                }, run.writer, context),
            );

            const completeFrame = liveConn.sent.find((f) => f.kind === 'complete');
            assert.ok(completeFrame, 'live complete frame emitted');
            assert.equal(completeFrame.success, false);
            assert.equal(completeFrame.aborted, false);
            assert.equal(completeFrame.exitCode, 1);
            assert.equal(completeFrame.terminalCode, item.expectedCode);
            assert.equal(
                completeFrame.terminalNativeStep,
                item.expectedCode ? item.step : undefined,
            );

            // Fast sub-100ms bypassPermissions failure recorded turn provenance before complete!
            const prov = readAntigravityTurnProvenance(quotaAppId);
            assert.equal(prov?.nativeStep, item.step);
            assert.equal(prov?.permissionMode, 'bypassPermissions');
            assert.equal(prov?.skipPermissions, true);

            // Verify recentCompleted listing + chat.subscribe(expectedRunId) WS replay vs normal browser subscribe.
            const recent = chatRunRegistry.listRecentCompletedRuns().find((r) => r.sessionId === quotaAppId);
            assert.ok(recent);
            assert.equal(recent.runId, run.runId);
            assert.equal(recent.lastSeq, completeFrame.seq);

            const subSocket = new EventEmitter();
            subSocket.readyState = 1;
            const subFrames = [];
            subSocket.send = (raw) => subFrames.push(JSON.parse(raw));
            handleChatConnection(subSocket, { user: { id: 1 } }, {
                runtime: {
                    hasRuntime: () => true,
                    hasBackgroundWork: () => false,
                    isBackgroundWorkPending: () => false,
                    getPendingApprovalsForSession: () => [],
                    getBackgroundTasksForSession: () => [],
                },
            });
            const sendSub = (frame) => subSocket.listeners('message')[0](JSON.stringify(frame));

            // Normal browser subscribe (no expectedRunId) does NOT replay completed frames.
            sendSub({ type: 'chat.subscribe', sessions: [{ sessionId: quotaAppId, lastSeq: 0 }] });
            assert.equal(subFrames.filter((f) => f.kind === 'complete').length, 0);

            // Sidecar subscribe with expectedRunId replays exact run frames ending with complete + terminalCode!
            subFrames.length = 0;
            sendSub({
                type: 'chat.subscribe',
                sessions: [{
                    sessionId: quotaAppId,
                    lastSeq: 0,
                    replayScope: 'current_run',
                    expectedRunId: run.runId,
                }],
            });
            const ack = subFrames.find((f) => f.kind === 'chat_subscribed');
            assert.ok(ack);
            assert.equal(ack.activeRunId, run.runId);
            assert.equal(ack.stale, false);
            assert.equal(ack.replayCompleteForCurrentRun, true);
            const replayedComplete = subFrames.find((f) => f.kind === 'complete');
            assert.ok(replayedComplete);
            assert.equal(replayedComplete.terminalCode, item.expectedCode);
            assert.equal(replayedComplete.terminalNativeStep, item.expectedCode ? item.step : undefined);
            subSocket.emit('close');
        }
    }
    finally {
        delete process.env.STRICT_TEST_CONTROL_FILE;
        connectedClients.delete(liveConn);
        fs.rmSync(controlFile, { force: true });
        fs.rmSync(convDbPath, { force: true });
        summary.prepare('UPDATE conversation_summaries SET last_user_input_step_index = 17, not_fully_idle = 0 WHERE conversation_id = ?').run(nativeId);
    }
});

test.after(async () => {
    await closeAntigravityAcpSessions();
    chatRunRegistry.clearAll();
    closeConnection();
    summary.close();
    fs.rmSync(fixture, { recursive: true, force: true });
});
