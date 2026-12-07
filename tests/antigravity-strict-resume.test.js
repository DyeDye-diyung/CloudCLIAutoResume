// Copy beside the fork ACP runtime tests in an isolated, patched fork app.
import assert from 'node:assert/strict';
import { EventEmitter } from 'node:events';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import test from 'node:test';
import Database from 'better-sqlite3';
import { closeConnection, initializeDatabase, sessionsDb } from '../../database/index.js';
import { handleChatConnection } from '../../websocket/services/chat-websocket.service.js';
import { chatRunRegistry } from '../../websocket/services/chat-run-registry.service.js';
import { AntigravityRuntimeProvider, closeAntigravityAcpSessions } from '../list/antigravity/antigravity-runtime.provider.js';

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
fs.writeFileSync(process.env.CLOUDCLI_ANTIGRAVITY_PATH, `#!/usr/bin/env node
const fs = require('node:fs');
const readline = require('node:readline');
if (process.argv.includes('--version')) {
  console.log('1.5.25');
  process.exit(0);
}
readline.createInterface({input: process.stdin}).on('line', line => {
  const frame = JSON.parse(line);
  if (frame.id === undefined) return;
  const {id, method, params} = frame;
  fs.appendFileSync(process.env.STRICT_TEST_CALLS, JSON.stringify({method, model:params?.modelId, mode:params?.modeId}) + '\\n');
  let result = {};
  let error;
  if (method === 'initialize') result = {protocolVersion:1};
  if (method === 'session/load') result = {
    sessionId:process.env.STRICT_TEST_NATIVE,
    modes:{availableModes:[{id:'accept-edits'}]},
    models:{currentModelId:'other-model', availableModels:[{modelId:'gemini-4-neon-high'}]},
  };
  if (method === 'session/set_model' && process.env.STRICT_TEST_REJECT === 'model') error = {code:-32000,message:'mock model rejected'};
  if (method === 'session/set_mode' && process.env.STRICT_TEST_REJECT === 'mode') error = {code:-32000,message:'mock mode rejected'};
  if (method === 'session/prompt') result = {stopReason:'end_turn'};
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
            assert.deepEqual(frames.filter(frame => frame.method.startsWith('session/set_')), [
                { method: 'session/set_mode', mode: 'accept-edits' },
                { method: 'session/set_model', model: nativeModel },
            ]);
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

test.after(async () => {
    await closeAntigravityAcpSessions();
    chatRunRegistry.clearAll();
    closeConnection();
    summary.close();
});
