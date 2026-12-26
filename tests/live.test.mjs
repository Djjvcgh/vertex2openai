import assert from 'node:assert/strict';
import test from 'node:test';
import { setImmediate as settle } from 'node:timers/promises';
import { watchStream } from '../tavern-recovery/live.js';

const endpoint = '/api/backends/chat-completions/generate';
const cached = { can_resume: true, status: 'ok', text: 'first second' };

async function session(t, { headers = false, prefix = 'first ' } = {}) {
    const network = Promise.withResolvers(), next = Promise.withResolvers();
    const frames = [], requests = [], shown = [];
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
        return Promise.resolve({ status: host.reply ? 200 : 202, json: () => host.reply });
    };
    const before = globalThis.fetch;
    Object.assign(globalThis, { window: globalThis, document: {}, fetch: original, toastr: { info() {}, warning() {} } });
    t.mock.timers.enable({ apis: ['Date', 'setTimeout'], now: 100 });
    const watcher = watchStream(run, async () => host.matches, visible => shown.push(visible), () => {});
    t.after(() => { watcher.close(); globalThis.fetch = before; });
    assert.equal(await fetch('/other'), 'other');
    const response = fetch(endpoint, { method: 'POST', signal: p.abortController.signal, body: run.token });
    assert.equal(fetch, original);
    Object.assign(host, { p, network, next, frames, requests, shown, watcher, response });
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

test('idle checks only status, active retry is left alone, double click resumes once', async t => {
    const h = await session(t);
    h.reply = null;
    t.mock.timers.tick(11999);
    assert.equal(h.requests.length, 2);
    t.mock.timers.tick(1);
    await settle();
    assert.deepEqual(h.shown, []);
    assert.equal(h.signal.aborted, false);
    h.reply = cached;
    t.mock.timers.tick(5000);
    await settle();
    assert.deepEqual(h.shown, [true]);
    await Promise.all([h.watcher.resume(), h.watcher.resume()]);
    await h.done;
    h.next.resolve('late');
    await settle();
    assert.deepEqual(h.frames, ['first ', cached.text]);
    assert.equal(h.signal.aborted, true);
    assert.equal(h.p.abortController.signal.aborted, false);
    assert.deepEqual(h.shown, [true, false]);
    t.mock.timers.tick(60000);
    assert.deepEqual(h.requests.slice(2).map(url => url.split('/').pop()), ['status', 'status', 'recover']);
});

test('stuck headers resume as one native SSE response', async t => {
    const h = await session(t, { headers: true });
    await h.watcher.resume();
    const response = await h.response, body = await response.text();
    assert.equal(response.headers.get('content-type'), 'text/event-stream');
    assert.ok(body.includes(cached.text));
    assert.equal(body.split('[DONE]').length, 2);
    h.network.resolve({ ok: true });
    assert.equal(h.p.abortController.signal.aborted, false);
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
