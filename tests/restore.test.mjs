// Node 22.15+ or 24: node --test tests/restore.test.mjs
// Exercise the real extension click handler with a minimal Tavern host.
import assert from 'node:assert/strict';
import { registerHooks } from 'node:module';
import test from 'node:test';

const listeners = new Map();
const events = new Proxy({}, { get: (_, name) => name });
const bus = {
    on(type, fn) {
        if (!listeners.has(type)) listeners.set(type, new Set());
        listeners.get(type).add(fn);
    },
    removeListener(type, fn) { listeners.get(type).delete(fn); },
    async emit(type, ...args) {
        for (const fn of [...listeners.get(type) || []]) await fn(...args);
    },
};
let click, ctx, response, log, saved, nested, ticket = 0;
const storage = new Map();
const form = { prepend() {} };
Object.assign(globalThis, {
    bus, events,
    SillyTavern: { getContext: () => ctx },
    window: { addEventListener() {} },
    document: {
        createElement: () => ({ style: {}, addEventListener: (_, fn) => { click = fn; } }),
        querySelector: name => name === '#send_form' ? form : null,
    },
    toastr: { success() {}, info() {}, warning() {} },
    fetch: async () => ({ status: 200, json: async () => response }),
});
Object.defineProperty(globalThis, 'localStorage', { value: {
    getItem: k => storage.get(k), setItem: (k, v) => storage.set(k, v), removeItem: k => storage.delete(k),
} });
const stubs = {
    '/scripts/events.js': 'export const eventSource = globalThis.bus, event_types = globalThis.events;',
    '/scripts/user.js': 'export const getCurrentUserHandle = () => "local";',
    '/script.js': 'export const isGenerating = () => false, cleanUpMessage = x => x.getMessage.replace("RAW", "text");',
};
const hooks = registerHooks({
    resolve(name, ctx, next) {
        if (!stubs[name]) return next(name, ctx);
        return { url: 'data:text/javascript,' + encodeURIComponent(stubs[name]), shortCircuit: true };
    },
});
const ui = await import('../tavern-recovery/restore.js');
hooks.deregister();

// Model a listener that updates variables, rewrites the body and can itself
// trigger a render, as Tavern Helper does from setChatMessages.
bus.on(events.MESSAGE_RECEIVED, async (id, mode) => {
    log.push(mode);
    await Promise.resolve();
    const m = ctx.chat[id];
    m.points = (m.points ?? 7) + 3;
    m.mes += '\n<StatusPlaceHolderImpl/>';
    if (nested) await bus.emit(events.CHARACTER_MESSAGE_RENDERED, id);
});
bus.on(events.CHARACTER_MESSAGE_RENDERED, () => log.push('render'));

let clock = Date.now();
Date.now = () => clock;
async function setup(type = 'normal', target) {
    clock += 4000;
    storage.clear();
    log = [];
    nested = false;
    saved = undefined;
    response = { status: 'ok', text: 'RAW reply', model: 'example' };
    ctx = {
        characterId: 0, characters: [{ name: 'test', avatar: 'a.png' }],
        getCurrentChatId: () => 'room', chat: [{ is_user: true, mes: 'prompt' }],
        streamingProcessor: { type, timeStarted: clock },
        addOneMessage() {}, scrollChatToBottom() {},
        async saveChat() { log.push('save'); saved = structuredClone(this.chat.at(-1)); },
    };
    if (target) ctx.chat.push(target);
    await bus.emit(events.GENERATION_STARTED, type);
    await ui.remember({ processor: ctx.streamingProcessor, base: 'http://localhost/v1/replies/', ticket: ++ticket }, () => true);
}
test.after(() => ui.forget(ticket));

test('one ordered update even with concurrent clicks, nested renders and reload', async () => {
    await setup();
    nested = true;
    await Promise.all([click(), click()]);
    assert.deepEqual(log, ['normal', 'render', 'save']);
    assert.equal(saved.points, 10);
    assert.equal(saved.swipes[0], 'text reply\n<StatusPlaceHolderImpl/>');
    ctx.chat = structuredClone(ctx.chat);
    await bus.emit(events.CHAT_CHANGED);
    await click();
    assert.equal(log.length, 3);
    assert.ok(!JSON.stringify([...storage.values()]).includes('text reply'));
});

test('same partial already handled by Tavern keeps its variables', async () => {
    await setup();
    ctx.chat.push({ mes: 'text', gen_started: clock });
    await bus.emit(events.MESSAGE_RECEIVED, 1, 'normal');
    await click();
    assert.equal(saved.points, 10);
    assert.equal(saved.mes, 'text reply\n\n<StatusPlaceHolderImpl/>');
    assert.deepEqual(log, ['normal', 'save']);
});

test('error event on the unloading page without a saved reply does not suppress recovery', async () => {
    await setup();
    ctx.chat.push({ mes: 'text', gen_started: clock });
    await bus.emit(events.MESSAGE_RECEIVED, 1, 'normal');
    ctx.chat.pop();
    await bus.emit(events.CHAT_CHANGED);
    clock += 4000;
    log = [];
    await click();
    assert.deepEqual(log, ['normal', 'render', 'save']);
    assert.equal(saved.points, 10);
});

test('continue dispatches its real mode despite existing EJS state', async () => {
    await setup('continue', { mes: 'prefix ', swipe_id: 0, is_ejs_processed: [true] });
    await click();
    assert.deepEqual(log, ['continue', 'render', 'save']);
    assert.equal(saved.mes, 'prefix text reply\n<StatusPlaceHolderImpl/>');
});

test('identical swipe with an MVU marker is not an additional update', async () => {
    const mes = 'text reply\n\n<StatusPlaceHolderImpl/>';
    await setup('swipe', { mes, swipe_id: 0, swipes: [mes] });
    await click();
    assert.deepEqual(log, []);
    assert.equal(ctx.chat[1].swipes.length, 1);
});

test('a chat change during the fetch cancels the write', async () => {
    await setup();
    const oldFetch = fetch;
    globalThis.fetch = async () => {
        await bus.emit(events.CHAT_CHANGED);
        return oldFetch();
    };
    try { await click(); } finally { globalThis.fetch = oldFetch; }
    assert.deepEqual(log, []);
    assert.equal(ctx.chat.length, 1);
});
