// Loaded only for a previously handled partial reply. Never re-emit Tavern
// lifecycle events or run any template/macro code from the recovered body.
const zodHook = 'mag_command_parsed_for_zod';
const maxCommands = 256;
const variableAt = m => m?.variables?.[m.swipe_id ?? 0];

function previous(chat, index) {
    for (let i = index - 1; i >= 0; i--) {
        const data = variableAt(chat[i]);
        if (data?.stat_data && data.schema != null) return data;
    }
}

// Keep offsets in the original string. A split tag or JSON array only becomes
// executable at the end of </json_patch>, not at the end of </update>.
function patches(text, boundary) {
    const tags = /<(\/?)\s*(think|thinking|reasoning|analysis|analyze|json_?patch)\b[^<>]*>|<!--[\s\S]*?(?:-->|$)/gi;
    const ops = [];
    let depth = 0, start = -1, added = false;
    for (const token of text.matchAll(tags)) {
        if (!token[2]) {
            if (token[0].includes('mvu:discard-incomplete-json-patch')) throw Error();
            continue;
        }
        const end = token.index + token[0].length;
        if (!/^json/i.test(token[2])) {
            depth = Math.max(0, depth + (token[1] ? -1 : 1));
            continue;
        }
        if (depth) continue;
        if (!token[1]) {
            if (start >= 0) throw Error();
            start = end;
            continue;
        }
        if (start < 0 || !/^<\/\s*json_?patch\s*>$/i.test(token[0])) throw Error();
        const raw = text.slice(start, token.index).trim().replace(/^```(?:json)?\s*([\s\S]*?)\s*```$/i, '$1');
        const block = JSON.parse(raw);
        if (!Array.isArray(block)) throw Error();
        for (const op of block) {
            if (ops.length >= maxCommands) throw Error();
            ops.push(op);
        }
        if (block.length && end > boundary) added = true;
        start = -1;
    }
    if (!added) return;
    // Mixing legacy commands with JSON patches could drop an earlier change.
    if (/\b_\s*\.\s*(?:set|insert|assign|add|delete|remove|unset|move)\s*\(/i.test(text)) throw Error();
    return ops;
}

function command(op) {
    const { path, value } = op;
    if (typeof path !== 'string' || !path.startsWith('/')) throw Error();
    const keys = path.slice(1).split('/').map(k => k.replaceAll('~1', '/').replaceAll('~0', '~'));
    if (keys.some(k => !k || ['__proto__', 'prototype', 'constructor', '$internal'].includes(k))) throw Error();
    const types = { replace: 'set', delta: 'add', add: 'insert', remove: 'delete' };
    if (typeof op.op !== 'string' || !Object.hasOwn(types, op.op) ||
        (op.op !== 'remove' && value === undefined)) throw Error();
    if (op.op === 'delta' && !Number.isFinite(value)) throw Error();
    const key = op.op === 'add' ? keys.pop() : null;
    const args = [keys.map(k => '[' + JSON.stringify(k) + ']').join('')];
    if (key !== null) args.push(JSON.stringify(key));
    if (op.op !== 'remove') args.push(JSON.stringify(value));
    return { type: types[op.op], args, full_match: JSON.stringify(op), reason: 'json_patch' };
}

async function calculate(bus, base, current, ops) {
    const commands = ops.map(command);
    const source = '<json_patch>' + JSON.stringify(ops) + '</json_patch>';
    if (source.includes('{{') || source.includes('<%')) throw Error();
    const hooks = bus.events;
    if (hooks?.[zodHook]?.length) {
        // The schema adapter consumes validated commands. Calling the full
        // parser here would also run unrelated MVU update listeners.
        if (hooks[zodHook].length !== 1) throw Error();
        const draft = { stat_data: structuredClone(base.stat_data) };
        let failed = false;
        await bus.emit(zodHook, draft, commands, source, () => { failed = true; });
        if (failed || commands.length === ops.length) throw Error();
        // The prior floor can still have a plain MVU schema even though
        // the active swipe was already initialized by the Zod adapter.
        return { stat_data: draft.stat_data, schema: current?.schema ?? base.schema };
    }
    // Plain MVU can parse on a private copy. If additional scripts subscribe
    // to its command/update events, don't replay them behind the user's back.
    const hasListeners = !hooks || Object.keys(hooks).some(name =>
        /^mag_(?:command_parsed|variable_updat)/.test(name) && hooks[name]?.length);
    if (typeof base.schema !== 'object' || typeof current?.schema === 'string' ||
        !globalThis.Mvu?.parseMessage || hasListeners) throw Error();
    const next = await globalThis.Mvu.parseMessage(source, {
        stat_data: base.stat_data, schema: base.schema, initialized_lorebooks: base.initialized_lorebooks,
    });
    if (!next?.stat_data || !next.schema) throw Error();
    return next;
}

export async function repairVariables(chat, index, msg, boundary, bus) {
    const ops = patches(msg.mes, boundary);
    if (!ops) return false;
    const base = previous(chat, index);
    if (!base) throw Error();
    const slot = msg.swipe_id, current = variableAt(msg);
    const next = await calculate(bus, base, current, ops);
    // Preserve non-MVU fields, EJS state and all inactive swipes. No snapshot
    // of chat variables is retained by the extension.
    const data = { ...current, stat_data: next.stat_data, schema: next.schema };
    if (base.initialized_lorebooks) data.initialized_lorebooks ??= structuredClone(base.initialized_lorebooks);
    for (const name of ['display_data', 'delta_data']) {
        if (next[name] === undefined) delete data[name];
        else data[name] = next[name];
    }
    msg.variables = Array.isArray(msg.variables) ? msg.variables.slice() : Object.assign([], msg.variables);
    msg.variables[slot] = data;
    return true;
}
