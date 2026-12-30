// Logs in to the management interface at an identity provider, in a real browser: node tests/harness/web_login.cjs <address>
// Run by oauth2.py, which has the broker and the provider.
const { chromium } = require('playwright');

async function main(address) {
    const browser = await chromium.launch();
    // (the provider's certificate is of an authority that only the test knows)
    const context = await browser.newContext({ ignoreHTTPSErrors: true });
    const page = await context.newPage();
    page.setDefaultTimeout(10000);
    const bad = [];
    page.on('pageerror', e => bad.push(e.message));
    await page.goto(address);
    await page.locator('button#login').click();
    await page.waitForFunction(() => {
        const h = document.querySelector('#main h1');
        return h && h.innerText.trim().startsWith('Overview');
    });
    const who = (await page.innerText('#logout')).replace(/\s+/g, ' ');
    if (!who.includes('ann')) throw new Error('logged in as ' + who);
    await page.goto(address + '#/queues');
    await page.waitForFunction(() => document.querySelector('#main h1').innerText.trim().startsWith('Queues'));
    await page.locator('#logout input[type=submit], #logout button').first().click();
    await page.waitForFunction(() => document.body.innerText.includes('signed out') || document.querySelector('button#login'));
    if (bad.length) throw new Error(bad.join('; '));
    console.log('logged in as ann, and out');
    await browser.close();
}
main(...process.argv.slice(2)).catch(e => { console.error(e); process.exit(1); });
