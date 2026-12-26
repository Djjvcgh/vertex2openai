import assert from 'node:assert/strict';
import { getEventListeners } from 'node:events';
import test from 'node:test';
import { setImmediate as settle } from 'node:timers/promises';
import { watchStream } from '../tavern-recovery/live.js';

const endpoint = '/api/backends/chat-completions/generate';
const cached = { can_resume: true, status: 'ok', text: 'first second' };

function visibility(hidden) {
    document.hidden = hidden;
    document.dispatchEvent(new Event('visibilitychange'));
}

async function session(t, { headers = false, prefix = 'first ', hidden = false } = {}) {
    const network = Promise.withResolvers(), next = Promise.withResolvers();
    const frames = [], requests = [];
    const host = { matches: true, reply: cached };
    const p = {
        abortController: new AbortController(), result: '',
        async generate() {
            for await (const frame of this.generator()) {
                frames.push(frame.text);
                this.result = frame.text;
            }
        },
    };
    const run = { processor: p, token: 'run-id', ticket: 'ticket', base: 'http://localhost/v1/replies/' };
    const original = (input, options) => {
        requests.push(input);
        if (input === endpoint) {
            host.signal = options.signal;
            return network.promise;
        }
        if (input === '/other') return Promise.resolve('other');
        assert.deepEqual(options.headers, { 'X-Vertex-Read': 'ticket' });
        const result = input.endsWith('/recover') ? host.download ?? host.reply : host.reply;
        return Promise.resolve({ status: result ? 200 : 202, json: () => result });
    };
    const before = globalThis.fetch;
    const document = Object.assign(new EventTarget(), { hidden });
    Object.assign(globalThis, { window: globalThis, document, fetch: original, toastr: { info() {}, warning() {} } });
    t.mock.timers.enable({ apis: ['Date', 'setTimeout'], now: 100 });
    const watcher = watchStream(run, async () => host.matches, () => {});
    t.after(() => { watcher.close(); globalThis.fetch = before; });
    assert.equal(await fetch('/other'), 'other');
    const response = fetch(endpoint, { method: 'POST', signal: p.abortController.signal, body: run.token });
    assert.equal(fetch, original);
    Object.assign(host, { p, network, next, frames, requests, watcher, response, run });
    if (!headers) {
        network.resolve({ ok: true });
        await response;
        p.generator = async function* () {
            if (prefix) yield { text: prefix };
            yield { text: await next.promise };
        };
        host.done = p.generate();
        await settle();
    }
    return host;
}

test('idle checks only status, active retry is left alone, completed reply resumes automatically once', async t => {
    const h = await session(t);
    h.reply = null;
    t.mock.timers.tick(11999);
    assert.equal(h.requests.length, 2);
    t.mock.timers.tick(1);
    await settle();
    assert.equal(h.requests.at(-1), h.run.base + 'status');
    assert.equal(h.signal.aborted, false);
    h.reply = cached;
    t.mock.timers.tick(5000);
    await settle();
    assert.equal(h.signal.aborted, true);
    await h.done;
    h.next.resolve('late');
    await settle();
    assert.deepEqual(h.frames, ['first ', cached.text]);
    assert.equal(h.signal.aborted, true);
    assert.equal(h.p.abortController.signal.aborted, false);
    t.mock.timers.tick(60000);
    assert.deepEqual(h.requests.slice(2).map(url => url.split('/').pop()), ['status', 'status', 'recover']);
});

test('stuck headers automatically resume as one native SSE response for a script text envelope', async t => {
    const h = await session(t, { headers: true });
    h.run.allowTextTool = true;
    h.reply = { ...cached, text_tool: true };
    t.mock.timers.tick(12000);
    await settle();
    assert.equal(h.signal.aborted, true);
    const response = await h.response, body = await response.text();
    assert.equal(response.headers.get('content-type'), 'text/event-stream');
    assert.ok(body.includes(cached.text));
    assert.equal(body.split('[DONE]').length, 2);
    h.network.resolve({ ok: true });
    assert.equal(h.p.abortController.signal.aborted, false);
});

test('native tools, unsafe envelopes and mismatched partials are left alone', async t => {
    const h = await session(t);
    h.reply = { ...cached, text_tool: true };
    t.mock.timers.tick(12000);
    await settle();
    assert.equal(h.requests.at(-1), h.run.base + 'status');
    h.run.allowTextTool = true;
    h.p.toolCalls = [{ id: 'native' }];
    await h.watcher.resume();
    h.p.toolCalls = [];
    h.reply = { ...cached, text_tool: true, clipped: true };
    await h.watcher.resume();
    assert.equal(h.signal.aborted, false);
    h.reply = { ...cached, text_tool: true };
    await Promise.all([h.watcher.resume(), h.watcher.resume()]);
    await h.done;
    assert.deepEqual(h.frames, ['first ', cached.text]);
});

test('foreground before the idle deadline resumes immediately, once, and removes the listener', async t => {
    const h = await session(t);
    assert.equal(getEventListeners(document, 'visibilitychange').length, 1);
    visibility(true);
    t.mock.timers.tick(50);
    visibility(false);
    assert.deepEqual(h.requests.slice(2), [h.run.base + 'status']);
    visibility(false);
    visibility(true);
    visibility(false);
    await settle();
    assert.deepEqual(h.frames, ['first ', cached.text]);
    await h.done;
    assert.equal(getEventListeners(document, 'visibilitychange').length, 0);
    h.next.resolve('late');
    visibility(true);
    visibility(false);
    t.mock.timers.tick(60000);
    await settle();
    assert.deepEqual(h.requests.slice(2), [h.run.base + 'status', h.run.base + 'recover']);
});

test('foreground during a retry replaces the old timer and leaves a single poll loop', async t => {
    const h = await session(t);
    h.reply = null;
    t.mock.timers.tick(11998);
    visibility(true);
    visibility(false);
    await settle();
    visibility(false);
    t.mock.timers.tick(4999);
    await settle();
    assert.deepEqual(h.requests.slice(2), [h.run.base + 'status']);
    assert.equal(h.signal.aborted, false);
    h.reply = cached;
    t.mock.timers.tick(1);
    await settle();
    assert.deepEqual(h.requests.slice(2), [h.run.base + 'status', h.run.base + 'status', h.run.base + 'recover']);
    assert.deepEqual(h.frames, ['first ', cached.text]);
});

test('a stream started in the background checks on return even before headers', async t => {
    const h = await session(t, { headers: true, hidden: true });
    t.mock.timers.tick(60000);
    assert.equal(h.requests.length, 2);
    visibility(false);
    await settle();
    assert.equal(h.signal.aborted, true);
    assert.ok((await (await h.response).text()).includes(cached.text));
    assert.equal(getEventListeners(document, 'visibilitychange').length, 0);
});

test('a return between headers and the first body read survives an older status lookup', async t => {
    const h = await session(t, { headers: true });
    const old = Promise.withResolvers();
    h.reply = old.promise;
    visibility(true);
    visibility(false);
    h.network.resolve({ ok: true });
    await h.response;
    h.reply = cached;
    visibility(true);
    visibility(false);
    h.p.generator = async function* () { yield { text: await h.next.promise }; };
    const done = h.p.generate();
    await settle();
    assert.deepEqual(h.requests.slice(2), [h.run.base + 'status']);
    old.resolve(cached);
    await settle();
    assert.deepEqual(h.requests.slice(2), [h.run.base + 'status', h.run.base + 'status', h.run.base + 'recover']);
    assert.deepEqual(h.frames, [cached.text]);
    await done;
});

test('hidden page does not auto-resume and a changed chat stops a pending takeover', async t => {
    const h = await session(t);
    visibility(true);
    t.mock.timers.tick(60000);
    await settle();
    assert.equal(h.requests.length, 2);
    const delayed = Promise.withResolvers();
    h.download = delayed.promise;
    visibility(false);
    await settle();
    assert.equal(h.requests.at(-1), h.run.base + 'recover');
    h.matches = false;
    delayed.resolve(cached);
    await settle();
    assert.equal(h.signal.aborted, false);
    h.next.resolve('original');
    await h.done;
    assert.deepEqual(h.frames, ['first ', 'original']);
});

test('the original stream wins a race against automatic text-tool recovery', async t => {
    const h = await session(t);
    h.run.allowTextTool = true;
    h.reply = { ...cached, text_tool: true };
    const delayed = Promise.withResolvers();
    h.download = delayed.promise;
    visibility(true);
    visibility(false);
    await settle();
    assert.equal(h.requests.at(-1), h.run.base + 'recover');
    h.next.resolve('first live');
    await h.done;
    delayed.resolve(h.reply);
    await settle();
    assert.equal(h.signal.aborted, false);
    assert.deepEqual(h.frames, ['first ', 'first live']);
});

test('manual stop during automatic download and late packets cannot revive the request', async t => {
    const h = await session(t);
    const delayed = Promise.withResolvers();
    h.download = delayed.promise;
    visibility(true);
    visibility(false);
    await settle();
    assert.equal(h.requests.at(-1), h.run.base + 'recover');
    h.p.abortController.abort();
    assert.equal(getEventListeners(document, 'visibilitychange').length, 0);
    delayed.resolve(cached);
    h.next.resolve('late');
    await h.done;
    await settle();
    assert.deepEqual(h.frames, ['first ']);
});

test('original advances while cache is downloading', async t => {
    const h = await session(t);
    const delayed = Promise.withResolvers();
    h.reply = delayed.promise;
    const rescue = h.watcher.resume();
    await settle();
    h.next.resolve('first original');
    await h.done;
    delayed.resolve(cached);
    await rescue;
    assert.deepEqual(h.frames, ['first ', 'first original']);
    assert.equal(h.signal.aborted, false);
});

test('wrong context, unsafe content, mismatched prefix or stop cannot inject text', async t => {
    const h = await session(t);
    h.matches = false;
    await h.watcher.resume();
    h.matches = true;
    h.reply = { ...cached, can_resume: false };
    await h.watcher.resume();
    h.reply = { ...cached, text: 'different' };
    await h.watcher.resume();
    assert.equal(h.signal.aborted, false);
    h.reply = cached;
    const rescue = h.watcher.resume();
    h.p.abortController.abort();
    await rescue;
    await h.done;
    h.next.resolve('late');
    assert.deepEqual(h.frames, ['first ']);
});

test('when only the terminator is missing, no token is repeated', async t => {
    const h = await session(t, { prefix: cached.text });
    await h.watcher.resume();
    await h.done;
    assert.deepEqual(h.frames, [cached.text]);
});
