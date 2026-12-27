// The pages of the management interface in a real browser: node tests/harness/web_ui.cjs <address> [directory for pictures].
// Run by web_ui.py, which has the broker.
const { chromium } = require('playwright');

const PAGES = {
    'overview': ['#/', 'Overview'], 'connections': ['#/connections', 'Connections'], 'channels': ['#/channels', 'Channels'],
    'exchanges': ['#/exchanges', 'Exchanges'], 'exchange': ['#/exchanges/%2F/amq.topic', 'Exchange: amq.topic'],
    'queues': ['#/queues', 'Queues'], 'classic': ['#/queues/%2F/orders', 'Queue orders'],
    'quorum': ['#/queues/%2F/quorum', 'Queue quorum'], 'users': ['#/users', 'Users'], 'user': ['#/users/guest', 'User: guest'],
    'vhosts': ['#/vhosts', 'Virtual Hosts'], 'vhost': ['#/vhosts/%2F', 'Virtual Host: /'], 'policies': ['#/policies', 'Policies'],
    'limits': ['#/limits', 'Limits'], 'flags': ['#/feature-flags', 'Feature Flags'],
    'deprecated': ['#/deprecated-features', 'Deprecated Features'], 'node': ['#/nodes/rabbit%40localhost', 'Node rabbit@localhost'],
    'cluster': ['#/cluster-name', 'Cluster name'],
};

async function main(address, pictures) {
    const browser = await chromium.launch();
    const page = await browser.newPage({ viewport: { width: 1300, height: 1000 } });
    page.setDefaultTimeout(8000);
    let bad = [];
    page.on('pageerror', e => bad.push(e.message));
    page.on('response', r => { if (r.status() >= 400) bad.push(r.status() + ' ' + r.request().method() + ' ' + r.url()); });
    page.on('dialog', d => d.accept());
    const none = where => { if (bad.length) throw new Error(where + ': ' + bad.join('; ')); };
    const title = async t => page.waitForFunction(t => {
        const h = document.querySelector('#main h1');
        return h && h.innerText.replace(/\s+/g, ' ').trim().startsWith(t);
    }, t);
    const go = async (hash, t) => { await page.goto(address + hash); await title(t); await page.waitForTimeout(300); none(hash); };
    const text = async () => (await page.innerText('#main')).replace(/\s+/g, ' ');
    const until = async (what, why) => {
        for (let i = 0; i < 60; i++) {
            if (await what()) return;
            await page.waitForTimeout(200);
        }
        await page.screenshot({path: (pictures || '.') + '/ui-failed.png', fullPage: true});
        throw new Error('still not so: ' + why + '\n' + (await text()).slice(0, 600));
    };
    // Opens the part of the page with that heading, and gives back the form in it.
    const form = async heading => {
        const part = page.locator('.section-hidden, .section, .section-invisible, .section-visible', { has: page.locator('h2', { hasText: heading }) }).last();
        const f = part.locator('form').first();
        if (!await f.isVisible()) await part.locator('h2').first().click();
        await f.waitFor({ state: 'visible' });
        return f;
    };
    const send = async f => { await f.locator('input[type=submit]').click(); await page.waitForTimeout(500); };

    await page.goto(address);
    await page.fill('input[name=username]', 'guest');
    await page.fill('input[name=password]', 'wrong');
    await page.click('input[type=submit]');
    await page.waitForFunction(() => document.body.innerText.includes('Login failed'));
    bad = [];
    await page.reload();
    await page.fill('input[name=username]', 'guest');
    await page.fill('input[name=password]', 'guest');
    await page.click('input[type=submit]');
    await title('Overview');
    none('login');

    for (const [name, [hash, t]] of Object.entries(PAGES)) {
        await go(hash, t);
        if (pictures) await page.screenshot({ path: `${pictures}/ui-${name}.png`, fullPage: true });
    }

    // a queue: add it, bind it, publish to it, look at the message, purge it, delete it
    await go('#/queues', 'Queues');
    let f = await form('Add a new queue');
    await f.locator('input[name=name]').fill('from the ui/1');
    await send(f);
    await until(async () => (await text()).includes('from the ui/1'), 'the queue is in the list');
    await go('#/queues/%2F/from%20the%20ui%2F1', 'Queue from the ui/1');
    f = await form('Bindings');
    await f.locator('input[name=source]').fill('amq.direct');
    await f.locator('input[name=routing_key]').fill('a key');
    await send(f);
    await until(async () => (await text()).includes('Bindings (2)'), 'there is one more');
    await form('Bindings');  // (the page closes a part when its heading changes)
    await until(async () => (await text()).includes('amq.direct a key'), 'the binding is there');
    f = await form('Publish message');
    await f.locator('textarea[name=payload]').fill('hello <b>there</b>');
    await send(f);
    f = await form('Get messages');
    await send(f);
    await until(async () => (await text()).includes('hello <b>there</b>'), 'the message is shown');
    f = await form('Purge');
    await f.locator('input[type=submit]').click();
    none('queue');
    f = await form('Delete');
    await f.locator('input[type=submit]').click();
    await title('Queues');
    await until(async () => !(await text()).includes('from the ui/1'), 'the queue is gone');

    // streams
    const shows = async (hash, ...parts) => {
        await page.goto(address + hash);
        for (const p of parts) await until(async () => (await text()).includes(p), hash + ' shows ' + p);
        if (pictures) await page.screenshot({ path: pictures + '/ui-' + hash.replace(/[^a-z]+/g, '-') + '.png', fullPage: true });
        none(hash);
    };
    await shows('#/stream/connections', 'All stream connections (1)', 'guest', 'stream');
    await page.locator('#main table.list a[href^="#/stream/connections/"]').first().click();
    await until(async () => (await text()).includes('Publishers (1)') && (await text()).includes('Consumers (1)'), 'the stream connection');
    none('stream connection');
    await shows('#/queues/%2F/events', 'Stream publishers (1)', 'Consumers (1)');
    await page.locator('h2', { hasText: 'Stream publishers' }).click();
    await page.locator('h2', { hasText: 'Consumers (1)' }).click();
    await until(async () => (await text()).includes('writer') && (await text()).includes('stream.subid-5'), 'the publisher and the consumer');
    await shows('#/stream/super-streams', 'Add a new super stream');
    f = await form('Add a new super stream');
    await f.locator('input[name=name]').fill('invoices');
    await f.locator('input[name=partitions]').fill('2');
    await send(f);
    await shows('#/queues', 'invoices-0', 'invoices-1');

    // shovels: one with each protocol's fields, that is started again and deleted
    await shows('#/shovels', '... no shovels ...');
    await go('#/dynamic-shovels', 'Dynamic Shovels');
    f = await form('Add a new shovel');
    await f.locator('input[name=name]').fill('mover/1');
    await f.locator('input[name=amqp091-src-queue]').fill('move from');
    await f.locator('input[name=amqp091-src-prefetch-count]').fill('20');
    await f.locator('input[name=amqp091-dest-queue]').fill('move to');
    await f.locator('input[name=reconnect-delay]').fill('3');
    await f.locator('select[name=ack-mode]').selectOption('on-publish');
    await send(f);
    await until(async () => (await text()).includes('mover/1'), 'the shovel is in the list');
    f = await form('Add a new shovel');
    await f.locator('input[name=name]').fill('near');
    await f.locator('select[name=src-protocol-selector]').selectOption('local-src');
    await f.locator('input[name=local-src-queue]').fill('near from');
    await f.locator('select[name=dest-protocol-selector]').selectOption('local-dest');
    await f.locator('input[name=local-dest-queue]').fill('near to');
    await send(f);
    await until(async () => (await text()).includes('near'), 'the local one, too');
    await shows('#/shovels', 'mover/1 dynamic', 'near dynamic', 'move from queue', 'near to queue', 'unlimited');
    await until(async () => (await text()).split('running').length === 3, 'both run');
    await page.locator('#main tr', { hasText: 'mover/1' }).locator('input[value=Restart]').click();
    await until(async () => (await text()).split('running').length === 3, 'both run again');
    none('shovel restart');
    await shows('#/connections', 'Direct 0-9-1', 'Shovel');
    const row = page.locator('#main table.list tr', { hasText: 'Direct 0-9-1' }).first();
    await row.locator('a[href^="#/connections/"]').first().click();
    await until(async () => (await text()).includes('Channels (1)') && (await text()).includes('Direct 0-9-1'), 'its connection');
    none('direct connection');
    await shows('#/channels', 'rabbit@localhost');
    await shows('#/dynamic-shovels/%2F/mover%2F1', 'Dynamic Shovel: mover/1', 'move from', 'move to', '20', 'on-publish', 'never');
    f = await form('Delete this shovel');
    await f.locator('input[type=submit]').click();
    await title('Dynamic Shovels');
    await until(async () => !(await text()).includes('mover/1'), 'the shovel is gone');
    none('shovels');

    // the messages of a queue are moved by a shovel that deletes itself
    await go('#/queues/%2F/quorum', 'Queue quorum');
    f = await form('Move messages');
    await f.locator('input[name=dest-queue]').fill('moved');
    await send(f);
    await shows('#/queues', 'moved');
    await until(async () => (await page.locator('#main tr', { hasText: 'moved' }).first().innerText()).includes('100'), 'all are moved');

    // federation
    await go('#/federation', 'Federation Status');
    await until(async () => (await text()).includes('... no links ...'), 'nothing is federated');
    await go('#/federation-upstreams', 'Federation Upstreams');
    f = await form('Add a new upstream');
    await f.locator('input[name=name]').fill('origin');
    await f.locator('input[name=uri]').fill('amqp://');
    await f.locator('input[name=exchange]').fill('amq.topic');
    await f.locator('input[name=max-hops]').fill('2');
    await send(f);
    await until(async () => (await text()).includes('origin'), 'the upstream is in the list');
    await shows('#/federation', 'origin', 'federated exchange', 'running');
    await page.locator('#main input[value=Restart]').first().click();
    await page.waitForTimeout(500);
    await until(async () => (await text()).includes('running'), 'the link runs again');
    none('federation restart');
    await shows('#/federation-upstreams/%2F/origin', 'Federation Upstream: origin', 'amq.topic', 'on-confirm');
    f = await form('Delete this upstream');
    await f.locator('input[type=submit]').click();
    await title('Federation Upstreams');
    await until(async () => !(await text()).includes('origin'), 'the upstream is gone');
    await shows('#/federation', '... no links ...');

    // a user, a virtual host, a policy and an exchange
    await go('#/users', 'Users');
    f = await form('Add a user');
    await f.locator('input[name=username]').fill('ann');
    await f.locator('input[name=password]').fill('secret');
    await f.locator('input[name=password_confirm]').fill('secret');
    await f.locator('input[name=tags]').fill('monitoring');
    await send(f);
    await until(async () => (await text()).includes('ann monitoring'), 'the user is in the list');
    await go('#/vhosts', 'Virtual Hosts');
    f = await form('Add a new virtual host');
    await f.locator('input[name=name]').fill('stage');
    await send(f);
    await until(async () => (await text()).includes('stage'), 'the virtual host is in the list');
    await go('#/exchanges', 'Exchanges');
    f = await form('Add a new exchange');
    await f.locator('input[name=name]').fill('news');
    await send(f);
    await until(async () => (await text()).includes('news'), 'the exchange is in the list');
    await go('#/policies', 'Policies');
    f = await form('Add / update a policy');
    await f.locator('input[name=name]').fill('short');
    await f.locator('input[name=pattern]').fill('^s');
    await f.locator('input[name=definition_1_mfkey]').fill('max-length');
    await f.locator('input[name=definition_1_mfvalue]').fill('10');
    await f.locator('select[name=definition_1_mftype]').selectOption('number');
    await send(f);
    await until(async () => (await text()).includes('max-length: 10'), 'the policy is in the list');
    none('forms');

    await page.click('#logout input[type=submit]');
    await page.waitForSelector('input[name=username]');
    await browser.close();
}

main(process.argv[2], process.argv[3]).then(() => console.log('ok'), e => { console.log(String(e.stack || e)); process.exit(1); });
