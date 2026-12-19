import threading
import time

import nexusflow as nf
from nexusflow.lifecycle import _ACTIVE_PIPELINES


class PassiveSource(nf.Module):
    def is_passive_source(self) -> bool:
        return True

    def process(self, msg: nf.Message) -> None:
        pass


def test_fanout_and_send_to_routing():
    left_items = []
    right_items = []
    done = threading.Event()
    lock = threading.Lock()

    class RouterNode(nf.Module):
        def process(self, msg: nf.Message) -> None:
            v = msg.payload
            target = "router -> left" if v % 2 == 0 else "router -> right"
            res = self.send_to(target, nf.Message(v, source=self.name))
            assert res == nf.SendResult.OK

    class CollectSink(nf.Module):
        def __init__(self, name: str, bucket: list):
            super().__init__(name)
            self.bucket = bucket

        def process(self, msg: nf.Message) -> None:
            with lock:
                self.bucket.append(msg.payload)
                if len(left_items) + len(right_items) >= 6:
                    done.set()

    src = PassiveSource("src")
    router = RouterNode("router")
    left = CollectSink("left", left_items)
    right = CollectSink("right", right_items)

    builder = nf.PipelineBuilder()
    builder.add_module(src).add_module(router).add_module(left).add_module(right)
    builder.connect(src, router).connect(router, left).connect(router, right)

    pipe = builder.build(edge_queue_capacity=8)
    assert pipe in _ACTIVE_PIPELINES

    with pipe:
        for i in range(6):
            assert pipe.push("src", nf.Message(i)) == nf.PushResult.OK
        assert done.wait(timeout=5.0)

    assert left_items == [0, 2, 4]
    assert right_items == [1, 3, 5]


def test_drop_current_policy_triggers_on_dropped_hook():
    drops = []
    drop_event = threading.Event()

    class FastProducer(nf.Module):
        def __init__(self, name: str):
            super().__init__(name)
            self.sent = 0

        def has_drop_events(self) -> bool:
            return True

        def on_dropped(self, info: nf.DropInfo) -> None:
            drops.append((info.from_module, info.to_module, info.reason_name(), info.count))
            drop_event.set()

        def process(self, msg: nf.Message) -> None:
            self.sent += 1
            self.broadcast(nf.Message(self.sent, source=self.name))

    class VerySlowSink(nf.Module):
        def process(self, msg: nf.Message) -> None:
            time.sleep(0.05)

    prod = FastProducer("prod")
    slow = VerySlowSink("slow")
    builder = nf.PipelineBuilder()
    builder.add_module(prod).add_module(slow).connect(prod, slow)
    pipe = builder.build(edge_queue_capacity=1)
    pipe.context.with_queue_full_policy(nf.QueueFullPolicy.DROP_CURRENT)

    with pipe:
        assert drop_event.wait(timeout=5.0), "Expected on_dropped to fire under DROP_CURRENT"

    assert len(drops) >= 1
    assert drops[0][0] == "prod"
    assert drops[0][1] == "prod -> slow"
    assert drops[0][2] == "queue-full"
