import unittest
import threading
from unittest.mock import Mock

import cloudpickle

from kafi.helpers import decompress
from kafi.streams.topologynode import Expiry, Hopping, Tumbling
from kafi.streams.streams import Streams
from kafi.streams.topologynode import TopologyNode as Tn


class TestSourceExpiry(unittest.TestCase):
    def test_expiry_source_inserts_expire_operator_and_tracks_max_seen(self):
        source_name = "records"
        sink_name = "sink"
        ts_fun = lambda record: record["ts"]
        first = {"id": "first", "ts": 1}
        later = {"id": "later", "ts": 10}

        source = Tn.source(
            source_name,
            expiry=Expiry(ts_fun, lambda ts: ts + 5, split_interval_int=5),
        )
        self.assertEqual(source._name_str, "expire_op")
        source.to_zSet(Tn._from_records)
        topology = Tn.build(source.map(lambda record: record).sink(sink_name))
        topology.from_zSet(Tn._to_records)

        self.assertEqual(
            topology.process({source_name: [(first, 1)]})[sink_name],
            [(first, 1)],
        )
        self.assertCountEqual(
            topology.process({source_name: [(later, 1)]})[sink_name],
            [(first, -1), (later, 1)],
        )
        source_node = topology.get_source_nodes()[source_name]
        self.assertEqual(source_node.max_seen_ts_int, 10)
        saved_state = topology.get_source_process_state()
        self.assertEqual(saved_state[source_name]["max_seen_ts_int"], 10)

        topology.reset()
        self.assertIsNone(source_node.max_seen_ts_int)
        topology.set_source_process_state(saved_state)
        self.assertEqual(source_node.max_seen_ts_int, 10)

    def test_no_expiry_keeps_single_legacy_push_without_sorting(self):
        source_name = "records"
        ts_fun = lambda record: record["ts"]
        source = Tn.source(source_name)
        source.to_zSet(Tn._from_records)
        topology = Tn.build(
            source.expire(ts_fun, lambda ts: ts + 5)
            .map(lambda record: record)
            .sink("sink")
        )
        topology.from_zSet(Tn._to_records)
        records = [({"ts": 9}, 1), ({"ts": 1}, 1)]
        original_push = topology.push
        pushed = []

        def record_push(inputs):
            pushed.append(inputs)
            return original_push(inputs)

        topology.push = record_push
        topology.process({source_name: records})

        self.assertEqual(pushed, [{source_name: records}])
        self.assertEqual(topology.get_source_nodes()[source_name].max_seen_ts_int, None)

    def test_sources_are_processed_by_descending_priority(self):
        ts_fun = lambda record: record["ts"]
        early_source = Tn.source(
            "expiry",
            expiry=Expiry(ts_fun, lambda ts: ts + 100, split_interval_int=100),
            priority_int=-5,
        )
        later_source = Tn.source("lookup", priority_int=8)
        early_source.to_zSet(Tn._from_records)
        later_source.to_zSet(Tn._from_records)
        merged = early_source.map(lambda record: ("expiry", record)).merge(
            later_source.map(lambda record: ("lookup", record))
        )
        topology = Tn.build(merged.sink("sink"))

        pushed_node_ids = []
        evaluator_push = topology._evaluator.push

        def record_push(node_id, zset):
            pushed_node_ids.append(node_id)
            return evaluator_push(node_id, zset)

        topology._evaluator.push = record_push
        topology.process({
            "expiry": [({"ts": 1}, 1)],
            "lookup": [({"ts": 1}, 1)],
        })

        source_nodes = topology.get_source_nodes()
        self.assertEqual(
            pushed_node_ids,
            [source_nodes["lookup"]._output_nodeId,
             source_nodes["expiry"]._output_nodeId],
        )

    def test_source_priority_is_a_signed_byte(self):
        for value in (-128, 127):
            self.assertEqual(Tn.source("valid", priority_int=value)._priority_int, value)
        for value in (-129, 128):
            with self.subTest(value=value), self.assertRaises(ValueError):
                Tn.source("invalid", priority_int=value)

    def test_expiry_source_priority_defaults_and_window_classes(self):
        ts_fun = lambda record: record["ts"]
        normal_source = Tn.source("normal")
        expiry_source = Tn.source(
            "expiry", expiry=Tumbling(ts_fun, size_int=10)
        )

        self.assertEqual(normal_source._priority_int, 0)
        self.assertEqual(expiry_source.get_source_nodes()["expiry"]._priority_int, -1)
        self.assertEqual(Hopping(ts_fun, 10, 5).window_kind, "aligned")

    def test_streams_source_keeps_storage_config_on_raw_source(self):
        storage = Mock()
        ts_fun = lambda record: record["ts"]
        source = Streams.source(
            storage,
            "records",
            topic_str="records-topic",
            expiry=Expiry(ts_fun, lambda ts: ts + 5, split_interval_int=5),
            filler_fun=lambda ts: {"ts": ts, "value": None},
            priority_int=12,
            auto_offset_reset="earliest",
        )

        source_node = source.get_source_nodes()["records"]
        self.assertIs(source_node._topic_dict["storage"], storage)
        self.assertEqual(source_node._topic_dict["topic"], "records-topic")
        self.assertEqual(source_node._topic_dict["kwargs"], {"auto_offset_reset": "earliest"})
        self.assertEqual(source_node._priority_int, 12)

    def test_streams_consumes_sources_by_priority(self):
        consumed_topics = []

        class Consumer:
            def __init__(self, topic):
                self.topic = topic

            def consume(self):
                consumed_topics.append(self.topic)
                return []

            def close(self):
                pass

        class Storage:
            def consumer(self, topic, **kwargs):
                return Consumer(topic)

            def group_offsets(self, group):
                return {}

            def partitions(self, topic):
                return {topic: 1}

        ts_fun = lambda record: record["ts"]

        def consume_once(fact_priority=None):
            consumed_topics.clear()
            storage = Storage()
            dimension = Streams.source(storage, "dimension")
            facts = Streams.source(
                storage,
                "facts",
                expiry=Expiry(ts_fun, lambda ts: ts + 10, split_interval_int=10),
                priority_int=fact_priority,
            )
            merged = dimension.map(lambda record: record).merge(
                facts.map(lambda record: record)
            )
            built = Tn.build(merged.sink_fun(lambda records: None, "sink"))
            stop_event = threading.Event()
            Streams.streams_fun(
                built,
                {"sink": (lambda records: None, lambda: None)},
                stop_event=stop_event,
                step_fun=lambda _built, _offsets: stop_event.set(),
            )
            return list(consumed_topics)

        self.assertEqual(consume_once(), ["dimension", "facts"])
        self.assertEqual(consume_once(fact_priority=1), ["facts", "dimension"])

    def test_streams_checkpoint_saves_each_source_max_seen_timestamp(self):
        checkpoint_records = []

        class Consumer:
            def __init__(self, records):
                self.records = records

            def consume(self):
                return self.records

            def commit(self, offsets):
                pass

            def close(self):
                pass

        class Producer:
            def produce(self, value, key=None):
                checkpoint_records.append(value)

            def close(self):
                pass

        class Storage:
            def consumer(self, topic, **kwargs):
                return Consumer([{
                    "partition": 0,
                    "offset": 4,
                    "record": {"id": "r1", "ts": 25},
                }])

            def group_offsets(self, group):
                return {}

            def partitions(self, topic):
                return {topic: 1}

            def enable_auto_commit(self, enabled=None):
                return False

            def commit_after_processing(self, enabled=None):
                return None

            def exists(self, topic):
                return False

            def create(self, topic):
                return None

            def producer(self, topic, **kwargs):
                return Producer()

        storage = Storage()
        ts_fun = lambda record: record["ts"]
        source = Streams.source(
            storage,
            "records",
            expiry=Expiry(ts_fun, lambda ts: ts + 10, split_interval_int=10),
        )
        source.to_zSet(
            lambda messages, pack_fun: Tn.from_records(
                [message["record"] for message in messages], pack_fun
            )
        )
        built = Tn.build(source.map(lambda record: record).sink_fun(lambda _: None, "sink"))
        stop_event = threading.Event()
        Streams.streams_fun(
            built,
            {"sink": (lambda records: None, lambda: None)},
            checkpoint_storage=storage,
            checkpoint_topic_str="checkpoints",
            checkpoint_interval_float=-1,
            stop_event=stop_event,
            step_fun=lambda _built, _offsets: stop_event.set(),
        )

        self.assertEqual(len(checkpoint_records), 1)
        checkpoint = cloudpickle.loads(decompress(checkpoint_records[0]))
        self.assertEqual(
            checkpoint["source_process_state"]["records"]["max_seen_ts_int"],
            25,
        )


if __name__ == "__main__":
    unittest.main()
