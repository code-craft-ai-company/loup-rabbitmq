#!/usr/bin/env python3
"""The stream protocol with rstream, a real client. Needs `pip install rstream`; run tools/build.sh first."""
import asyncio, os, sys, traceback
from rstream import (AMQPMessage, Consumer, ConsumerOffsetSpecification, OffsetType, Producer, SuperStreamConsumer, SuperStreamProducer,
                     amqp_decoder, RouteType, CompressionType, FilterConfiguration, SuperStreamCreationOption)
from broker import Broker

B = None


def options(**kw):
    return dict(host="localhost", port=B.stream_port, username="guest", password="guest", **kw)


async def collect(consumer, stream, n, offset=None, **kw):
    out, done = [], asyncio.Event()

    async def on(msg, context):
        out.append((context.offset, bytes(msg)))
        if len(out) >= n:
            done.set()
    tag = await consumer.subscribe(stream=stream, callback=on, offset_specification=offset or ConsumerOffsetSpecification(OffsetType.FIRST), **kw)
    try:
        await asyncio.wait_for(done.wait(), 10)
    except asyncio.TimeoutError:
        pass
    return tag, out


async def plain():
    got = []
    async with Producer(**options()) as p:
        await p.create_stream("r1", exists_ok=True)

        async def confirmed(s):
            got.append(s.is_confirmed)
        for i in range(1000):
            await p.send("r1", b"m%d" % i, publisher_name="pub", on_publish_confirm=confirmed)
        while len(got) < 1000:
            await asyncio.sleep(0.01)
        await p.send_wait("r1", b"last", publisher_name="pub2")
        assert all(got)
        c = Consumer(**options())
        await c.start()
        tag, out = await collect(c, "r1", 1001)
        assert out == [(i, b"m%d" % i) for i in range(1000)] + [(1000, b"last")], len(out)
        await c.unsubscribe(tag)
        tag, out = await collect(c, "r1", 1, ConsumerOffsetSpecification(OffsetType.OFFSET, 700))
        assert out[0] == (700, b"m700"), out[:3]
        await c.unsubscribe(tag)
        await c.store_offset("r1", "me", 77)
        for _ in range(100):
            try:
                if await c.query_offset("r1", "me") == 77:
                    break
            except Exception:
                pass
            await asyncio.sleep(0.02)
        assert await c.query_offset("r1", "me") == 77
        await c.close()
        await p.delete_stream("r1")


async def compressed():
    async with Producer(**options()) as p:
        await p.create_stream("r2")
        for kind in [CompressionType.No, CompressionType.Gzip]:
            await p.send_sub_entry("r2", compression_type=kind, sub_entry_messages=[b"%s%d" % (kind.name.encode(), i) for i in range(100)])
        c = Consumer(**options())
        await c.start()
        _, out = await collect(c, "r2", 200)
        assert [m for _, m in out] == [b"%s%d" % (k, i) for k in (b"No", b"Gzip") for i in range(100)], out[:5]
        await c.close()
        await p.delete_stream("r2")


async def super_streams():
    async def key(m):
        return m.application_properties["id"]
    async with SuperStreamProducer(**options(), super_stream="r3", routing_extractor=key, routing=RouteType.Hash,
                                   super_stream_creation_option=SuperStreamCreationOption(n_partitions=3)) as p:
        for i in range(100):
            await p.send(AMQPMessage(body=b"%d" % i, application_properties={"id": str(i)}))
    out, done = {}, asyncio.Event()

    async def on(msg, context):
        out.setdefault(context.stream, []).append(int(bytes(msg.body if isinstance(msg.body, bytes) else b"".join(msg.body))))
        if sum(map(len, out.values())) == 100:
            done.set()
    c = SuperStreamConsumer(**options(), super_stream="r3")
    await c.start()
    await c.subscribe(on, offset_specification=ConsumerOffsetSpecification(OffsetType.FIRST), decoder=amqp_decoder)
    await asyncio.wait_for(done.wait(), 10)
    assert set(out) == {"r3-0", "r3-1", "r3-2"} and sorted(x for v in out.values() for x in v) == list(range(100)), out
    await c.close()


if __name__ == "__main__":
    B = Broker(os.path.join(([a for a in sys.argv[1:] if a.startswith("/")] or ["/tmp"])[0], "interop_rstream.log"), plugins=["rabbitmq_stream"])
    failed = 0
    try:
        for t in (plain, compressed, super_streams):
            try:
                asyncio.run(asyncio.wait_for(t(), 40))
                print("ok      " + t.__name__, flush=True)
            except Exception:
                failed += 1
                print("FAILED  " + t.__name__, flush=True)
                traceback.print_exc()
    finally:
        B.stop()
    sys.exit(1 if failed else 0)
