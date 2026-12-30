#!/usr/bin/env node
// Clients of HTTP/2, for http2.py: node http2_client.cjs TEST '{"port": ..., ...}'. Says what is wrong and ends with 1, or ends with 0.
"use strict";
const assert = require("assert/strict");
const crypto = require("crypto");
const fs = require("fs");
const http = require("http");
const http2 = require("http2");
const T = {};
const AUTH = "Basic " + Buffer.from("guest:guest").toString("base64");
const sleep = (ms) => new Promise((done) => setTimeout(done, ms));
async function until(f, what, ms = 8000) {
  const end = Date.now() + ms;
  for (;;) {
    const got = await f();
    if (got) return got;
    if (Date.now() > end) throw new Error("not in time: " + what);
    await sleep(10);
  }
}

function connect(url, more = {}) {
  return new Promise((done, failed) => {
    const s = http2.connect(url, { servername: "localhost", ...more, ca: more.ca && fs.readFileSync(more.ca) });
    s.once("error", failed);
    s.once("remoteSettings", () => { s.gone = false; s.on("error", () => {}); s.on("close", () => { s.gone = true; }); done(s); });
  });
}
// What comes of one request.
function ask(session, headers, body) {
  return new Promise((done, failed) => {
    const r = session.request({ ":path": "/", authorization: AUTH, ...headers }, { endStream: body === undefined });
    const parts = [];
    let head;
    r.on("response", (h) => { head = h; });
    r.on("data", (d) => parts.push(d));
    r.on("error", failed);
    r.on("close", () => done({ status: head && head[":status"], head, body: Buffer.concat(parts), code: r.rstCode }));
    if (body !== undefined) r.end(body);
  });
}
function older(port, path) {
  return new Promise((done, failed) => {
    http.get({ port, path, host: "localhost", headers: { authorization: AUTH }, agent: false }, (r) => {
      const parts = [];
      r.on("data", (d) => parts.push(d));
      r.on("end", () => done({ status: r.statusCode, body: Buffer.concat(parts) }));
    }).on("error", failed);
  });
}

T.management = async ({ port }) => {
  const s = await connect("http://localhost:" + port);
  assert.equal(s.remoteSettings.maxConcurrentStreams, 100);
  assert.equal(s.remoteSettings.maxHeaderListSize, 32768);
  assert.equal(s.remoteSettings.enableConnectProtocol, false);
  const all = await Promise.all(Array.from({ length: 60 }, (_, i) =>
    ask(s, { ":path": i % 2 ? "/api/whoami" : "/api/nodes/none" + i })));
  all.forEach((r, i) => {
    assert.equal(r.status, i % 2 ? 200 : 404);
    assert.equal(r.head.server, "Cowboy");
    if (i % 2) assert.equal(JSON.parse(r.body).name, "guest");
  });
  const put = { ":method": "PUT", ":path": "/api/queues/%2F/two", "content-type": "application/json" };
  assert.equal((await ask(s, put, "{\"durable\":true}")).status, 201);
  const q = await ask(s, { ":path": "/api/queues/%2F/two" });
  assert.equal(JSON.parse(q.body).name, "two");
  const none = await ask(s, { ":method": "DELETE", ":path": "/api/queues/%2F/two" });
  assert.equal(none.status, 204);
  assert.equal(none.head["content-length"], undefined);
  const head = await ask(s, { ":method": "HEAD", ":path": "/api/whoami" });
  assert.equal(head.status, 200);
  assert.equal(head.body.length, 0);
  assert.ok(Number(head.head["content-length"]) > 0);
  const wrong = await ask(s, { ":path": "/api/whoami", authorization: "Basic eDp5" });
  assert.equal(wrong.status, 401);
  assert.equal(wrong.head["www-authenticate"], undefined);
  const nobody = await ask(s, { ":path": "/api/whoami", authorization: "" });
  assert.equal(nobody.status, 401);
  assert.equal(nobody.head["www-authenticate"], 'Basic realm="RabbitMQ Management"');
  assert.equal((await ask(s, { ":method": "TRACE" })).status, 501);
  s.close();
};
T.large_bodies = async ({ port }) => {
  const s = await connect("http://localhost:" + port);
  // more than any window has at first, both ways
  const users = Array.from({ length: 3000 }, (_, i) => ({ vhost: "/", name: "policy-" + i,
    pattern: "^none-" + "x".repeat(100), definition: { "max-length": i },
    "apply-to": "queues", priority: 1 }));
  const r = await ask(s, { ":method": "POST", ":path": "/api/definitions", "content-type": "application/json" },
    JSON.stringify({ policies: users }));
  assert.equal(r.status, 204, r.body.toString());
  const [a, b] = await Promise.all([ask(s, { ":path": "/api/policies" }), ask(s, { ":path": "/api/policies" })]);
  assert.equal(JSON.parse(a.body).length, 3000);
  assert.deepEqual(a.body, b.body);
  assert.ok(a.body.length > 300000);
  const page = await ask(s, { ":path": "/js/main.js" });
  const same = await older(port, "/js/main.js");
  assert.equal(page.status, 200);
  assert.deepEqual(page.body, same.body);
  const packed = await ask(s, { ":path": "/api/policies", "accept-encoding": "gzip" });
  assert.equal(packed.head["content-encoding"], "gzip");
  assert.deepEqual(JSON.parse(require("zlib").gunzipSync(packed.body)).length, 3000);
  // one that nobody reads does not hold up the others
  const slow = s.request({ ":path": "/api/policies", authorization: AUTH });
  slow.pause();
  await new Promise((done) => slow.on("response", done));
  for (let i = 0; i < 5; i++) assert.equal((await ask(s, { ":path": "/api/whoami" })).status, 200);
  slow.close(http2.constants.NGHTTP2_CANCEL);
  assert.equal((await ask(s, { ":path": "/api/whoami" })).status, 200);
  s.close();
};
T.metrics = async ({ port }) => {
  const s = await connect("http://localhost:" + port);
  const r = await ask(s, { ":path": "/metrics" });
  assert.equal(r.status, 200);
  assert.ok(r.body.toString().includes("rabbitmq_identity_info"));
  s.close();
};
T.many_requests = async ({ port, count }) => {
  const s = await connect("http://localhost:" + port);
  for (let i = 0; i < count; i += 50) await Promise.all(Array.from({ length: 50 }, () => ask(s, { ":path": "/api/whoami" })));
  s.close();
  await until(() => s.gone, "the end");
};

// ---- WebSockets

class Socket {
  constructor(session, path, more) {
    this.messages = [];
    this.rest = Buffer.alloc(0);
    this.parts = [];
    this.closed = null;
    this.isOver = false;
    this.opened = new Promise((done, failed) => {
      this.r = session.request({ ":method": "CONNECT", ":protocol": "websocket", ":path": path, "sec-websocket-version": "13", ...more },
        { endStream: false });
      this.r.on("response", (h) => { this.head = h; done(h[":status"]); });
      this.r.on("error", (e) => { this.isOver = true; failed(e); });
      this.r.on("close", () => { this.isOver = true; done(0); });
      this.r.on("data", (d) => this.came(d));
    });
  }
  came(d) {
    this.rest = Buffer.concat([this.rest, d]);
    for (;;) {
      const b = this.rest;
      if (b.length < 2) return;
      let n = b[1] & 127, at = 2;
      if (n === 126) { if (b.length < 4) return; n = b.readUInt16BE(2); at = 4; }
      else if (n === 127) { if (b.length < 10) return; n = Number(b.readBigUInt64BE(2)); at = 10; }
      if (b.length < at + n) return;
      const content = b.subarray(at, at + n), op = b[0] & 15;
      this.rest = b.subarray(at + n);
      if (op === 8) { this.closed = n ? content.readUInt16BE(0) : 0; continue; }
      this.parts.push(content);
      if (b[0] & 128) { this.messages.push(Buffer.concat(this.parts)); this.parts = []; }
    }
  }
  send(data, op = 2) {
    const d = Buffer.from(data), mask = crypto.randomBytes(4);
    const head = d.length < 126 ? Buffer.from([128 | op, 128 | d.length])
      : d.length < 65536 ? Buffer.from([128 | op, 254, d.length >> 8, d.length & 255])
      : Buffer.concat([Buffer.from([128 | op, 255]), Buffer.alloc(8)]);
    if (d.length >= 65536) head.writeBigUInt64BE(BigInt(d.length), 2);
    for (let i = 0; i < d.length; i++) d[i] ^= mask[i & 3];
    this.r.write(Buffer.concat([head, mask, d]));
  }
  next(what = "a message", ms) { return until(() => this.messages.shift(), what, ms); }
}
const text = (s) => Buffer.concat([Buffer.from([Buffer.byteLength(s) >> 8, Buffer.byteLength(s) & 255]), Buffer.from(s)]);
function packet(first, ...parts) {
  const body = Buffer.concat(parts), size = [];
  let n = body.length;
  do { size.push((n % 128) | (n > 127 ? 128 : 0)); n = Math.floor(n / 128); } while (n);
  return Buffer.concat([Buffer.from([first, ...size]), body]);
}
async function mqtt(session, client, topic) {
  const w = new Socket(session, "/ws", { "sec-websocket-protocol": "mqtt" });
  assert.equal(await w.opened, 200);
  assert.equal(w.head["sec-websocket-protocol"], "mqtt");
  w.send(packet(0x10, text("MQTT"), Buffer.from([4, 0xc2, 0, 60]), text(client), text("guest"), text("guest")));
  assert.deepEqual([...await w.next("CONNACK")], [32, 2, 0, 0]);
  if (topic) {
    w.send(packet(0x82, Buffer.from([0, 1]), text(topic), Buffer.from([0])));
    assert.equal((await w.next("SUBACK"))[0], 0x90);
  }
  return w;
}
// The connections of a protocol that the management interface knows of.
async function listed(port, protocol) {
  const all = JSON.parse((await older(port, "/api/connections")).body);
  return all.filter((c) => (c.protocol || "").includes(protocol));
}

T.web_mqtt = async ({ port, api, ca }) => {
  const s = await connect("https://localhost:" + port, { ca });
  assert.equal(s.alpnProtocol, "h2");
  assert.equal(s.remoteSettings.enableConnectProtocol, true);
  const [a, b, c] = await Promise.all(["a", "b", "c"].map((n) => mqtt(s, "two-" + n, "t/" + n)));
  await until(async () => (await listed(api, "MQTT")).length === 3, "three connections");
  // in pieces, and larger than any window
  const large = crypto.randomBytes(300000);
  a.send(packet(0x30, text("t/b"), large));
  b.send(packet(0x30, text("t/c"), Buffer.from("small")));
  assert.deepEqual((await b.next("the large one")).subarray(-large.length), large);
  assert.ok((await c.next("the small one")).toString().endsWith("small"));
  const n = 2000;
  for (let i = 0; i < n; i++) c.send(packet(0x30, text("t/a"), Buffer.from("m" + i)));
  for (let i = 0; i < n; i++) assert.ok((await a.next("message " + i)).toString().endsWith("m" + i));
  // one says goodbye, the others stay
  a.send(packet(0xe0));
  await until(() => a.isOver, "the end of one");
  await until(async () => (await listed(api, "MQTT")).length === 2, "two connections");
  b.send(packet(0x30, text("t/c"), Buffer.from("still")));
  assert.ok((await c.next("another")).toString().endsWith("still"));
  // the client's side is closed without a word
  b.r.close(http2.constants.NGHTTP2_CANCEL);
  await until(async () => (await listed(api, "MQTT")).length === 1, "one connection");
  // somebody with the same client id takes its place
  const d = await mqtt(s, "two-c", "t/c");
  await until(() => c.isOver, "it is displaced");
  d.send(packet(0x30, text("t/c"), Buffer.from("me")));
  assert.ok((await d.next("one more")).toString().endsWith("me"));
  // and with their socket all go
  s.destroy();
  await until(async () => (await listed(api, "MQTT")).length === 0, "none");
};
T.refusals = async ({ port, stomp, ca }) => {
  const s = await connect("https://localhost:" + port, { ca });
  const said = async (path, more) => { const w = new Socket(s, path, more); const n = await w.opened.catch(() => 0); return n; };
  assert.equal(await said("/other", { "sec-websocket-protocol": "mqtt" }), 404);
  assert.equal(await said("/ws", {}), 400);
  assert.equal(await said("/ws", { "sec-websocket-protocol": "mqtt", "sec-websocket-version": "5" }), 400);
  assert.equal((await ask(s, { ":path": "/ws", "sec-websocket-protocol": "mqtt" })).status, 501);
  const w = await mqtt(s, "after", "x");
  w.send("not mqtt", 1);
  await until(() => w.closed === 1003 && w.isOver, "text is not taken");
  s.close();
  const t = await connect("https://localhost:" + stomp, { ca });
  const x = new Socket(t, "/ws", {});
  assert.equal(await x.opened, 200);
  x.send("CONNECT\nlogin:guest\npasscode:wrong\naccept-version:1.2\n\n\0", 1);
  assert.ok((await x.next("ERROR")).toString().startsWith("ERROR\n"));
  // it may try again
  x.send("CONNECT\nlogin:guest\npasscode:guest\naccept-version:1.2\n\n\0", 1);
  assert.ok((await x.next("CONNECTED")).toString().startsWith("CONNECTED\n"));
  t.close();
};
T.web_stomp = async ({ port, api, ca }) => {
  const s = await connect("https://localhost:" + port, { ca });
  const one = new Socket(s, "/ws", { "sec-websocket-extensions": "permessage-deflate" });
  const two = new Socket(s, "/ws", { "sec-websocket-protocol": "v12.stomp" });
  assert.equal(await one.opened, 200);
  assert.equal(await two.opened, 200);
  assert.equal(two.head["sec-websocket-protocol"], "v12.stomp");
  assert.ok(one.head["sec-websocket-extensions"].startsWith("permessage-deflate"));
  two.send("CONNECT\nlogin:guest\npasscode:guest\naccept-version:1.2\n\n\0", 1);
  assert.ok((await two.next("CONNECTED")).toString().startsWith("CONNECTED\n"));
  two.send("SUBSCRIBE\nid:1\ndestination:/topic/x\nreceipt:r\n\n\0", 1);
  await two.next("RECEIPT");
  two.send("SEND\ndestination:/topic/x\n\nhello\0", 1);
  assert.ok((await two.next("MESSAGE")).toString().includes("\n\nhello\0"));
  assert.equal((await listed(api, "STOMP")).length, 1);
  two.send(Buffer.from([3, 232]), 8);
  await until(() => two.closed === 1000 && two.isOver, "a proper goodbye");
  s.close();
};
// `ready` is a file that says when the alarm is there, and `over` one that asks for its end.
T.alarm = async ({ port, ca, ready, over }) => {
  const s = await connect("https://localhost:" + port, { ca });
  const [a, b] = [await mqtt(s, "al-a", "al/a"), await mqtt(s, "al-b", "al/b")];
  // only one that has published is held up
  a.send(packet(0x30, text("al/b"), Buffer.from("before")));
  await b.next("one before");
  fs.writeFileSync(ready + ".go", "");
  await until(() => fs.existsSync(ready), "the alarm");
  a.send(packet(0x30, text("al/b"), Buffer.from("later")));
  await sleep(700);
  assert.equal(b.messages.length, 0);
  // another one is heard still, on the same socket
  const w = new Socket(s, "/other", { "sec-websocket-protocol": "mqtt" });
  assert.equal(await w.opened, 404);
  fs.writeFileSync(over, "");
  assert.ok((await b.next("what was held up", 15000)).toString().endsWith("later"));
  s.close();
};
T.socket_rounds = async ({ port, ca, rounds }) => {
  const s = await connect("https://localhost:" + port, { ca });
  for (let i = 0; i < rounds; i++) {
    const all = await Promise.all(Array.from({ length: 10 }, (_, k) => mqtt(s, "r-" + k, "r/" + k)));
    all[0].send(packet(0x30, text("r/1"), Buffer.from("x")));
    await all[1].next();
    for (const w of all) w.send(packet(0xe0));
    await until(() => all.every((w) => w.isOver), "the ends");
  }
  s.close();
  await until(() => s.gone, "the end");
};

const [name, given] = process.argv.slice(2);
T[name](JSON.parse(given)).then(() => process.exit(0), (e) => { console.error(e.stack || e); process.exit(1); });
