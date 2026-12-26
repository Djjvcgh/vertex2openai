// Node 22.15+ or 24: node --test tests/restore.test.mjs
// Exercise the real extension click handler with a minimal Tavern host.
import assert from 'node:assert/strict';
import { registerHooks } from 'node:module';
import test from 'node:test';

const listeners = new Map();
const events = new Proxy({}, { get: (_, name) => name });
const bus = {
    get events() { return Object.fromEntries([...listeners].map(([k, fns]) => [k, [...fns]])); },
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
async function setup(type = 'normal', target, parentSwipe = 0) {
    clock += 4000;
    storage.clear();
    log = [];
    nested = false;
    saved = undefined;
    response = { status: 'ok', text: 'RAW reply', model: 'example' };
    ctx = {
        characterId: 0, characters: [{ name: 'test', avatar: 'a.png' }],
        getCurrentChatId: () => 'room', chat: [{ is_user: true, mes: 'prompt', swipe_id: parentSwipe }],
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

const zod = 'mag_command_parsed_for_zod';
const patch = n => '<json_patch>[{"op":"delta","path":"/clock","value":' + n + '}]</json_patch>';
const state = clock => ({ stat_data: { clock }, schema: { type: 'object' } });
async function partial(prefix, full, points = 9) {
    await setup('normal', undefined, 1);
    ctx.chat[0].variables = [state(99), state(7)];
    ctx.chat.push({
        mes: prefix + '\n<StatusPlaceHolderImpl/>', gen_started: clock, swipe_id: 1,
        swipes: ['old version', prefix], is_ejs_processed: [true, true],
        variables: [state(42), { ...state(points), schema: 'zod', custom: 'keep' }],
    });
    response.text = full;
}
function adapter(t, fn) {
    bus.on(zod, fn);
    t.after(() => bus.removeListener(zod, fn));
}

test('split patch is recomputed from the previous active swipe, without replaying plugins', async t => {
    const full = 'text ' + patch(2) + patch(3);
    await partial(full.slice(0, -5), full);
    const prior = structuredClone(ctx.chat[0]);
    adapter(t, (draft, commands) => {
        log.push('schema');
        assert.equal(draft.stat_data.clock, 7);
        for (const op of commands.splice(0)) {
            assert.equal(op.type, 'add');
            assert.equal(op.args[0], '["clock"]');
            draft.stat_data.clock += Number(op.args[1]);
        }
    });
    await click();
    await click();
    assert.deepEqual(log, ['schema', 'save']);
    assert.deepEqual(ctx.chat[0], prior);
    assert.deepEqual(saved.variables[0], state(42));
    assert.deepEqual(saved.variables[1], { stat_data: { clock: 12 }, schema: 'zod', custom: 'keep' });
    assert.deepEqual(saved.is_ejs_processed, [true, true]);
    assert.ok(!JSON.stringify([...storage.values()]).includes('stat_data'));
});

test('a new outer closing tag, incomplete JSON or thought example cannot replay a patch', async t => {
    adapter(t, () => log.push('unexpected'));
    const prefix = 'text <update>' + patch(2);
    for (const suffix of ['</update>', patch(3).slice(0, -1), '<think>' + patch(3) + '</think>',
        '<json_patch>broken</json_patch>', patch(3).replace('/clock', '/__proto__/bad')]) {
        await partial(prefix, prefix + suffix);
        await click();
        assert.deepEqual(log, ['save']);
        assert.equal(saved.variables[1].stat_data.clock, 9);
    }
});

test('a rejected schema never commits its partially modified draft', async t => {
    await partial('text', 'text ' + patch(3), 7);
    adapter(t, (draft, commands, source, fail) => {
        draft.stat_data.clock = 20;
        commands.pop();
        fail('invalid');
    });
    await click();
    assert.equal(ctx.chat[0].variables[1].stat_data.clock, 7);
    assert.equal(saved.variables[1].stat_data.clock, 7);
    assert.ok(saved.mes.includes(patch(3)));
});

test('no repair when no earlier MVU state exists or the chat changed during validation', async t => {
    adapter(t, async (draft, commands) => {
        log.push('schema');
        commands.pop();
        await bus.emit(events.CHAT_CHANGED);
    });
    await partial('text', 'text ' + patch(2));
    delete ctx.chat[0].variables;
    await click();
    assert.deepEqual(log, ['save']);
    assert.equal(saved.variables[1].stat_data.clock, 9);
    await partial('text', 'text ' + patch(2));
    await click();
    assert.deepEqual(log, ['schema']);
    assert.equal(saved, undefined);
});

test('plain MVU gets patches only, and is skipped when other update scripts are listening', async t => {
    const other = () => log.push('other');
    t.after(() => {
        delete globalThis.Mvu;
        bus.removeListener('mag_variable_update_ended', other);
    });
    globalThis.Mvu = { async parseMessage(text, base) {
        log.push('parse');
        assert.equal(base.stat_data.clock, 7);
        assert.equal(text, patch(3));
        return state(10);
    } };
    for (const subscribed of [false, true]) {
        if (subscribed) bus.on('mag_variable_update_ended', other);
        await partial('text', 'text ' + patch(3), 7);
        ctx.chat[1].variables[1].schema = {};
        await click();
        assert.deepEqual(log, subscribed ? ['save'] : ['parse', 'save']);
        assert.equal(saved.variables[1].stat_data.clock, subscribed ? 7 : 10);
    }
});
