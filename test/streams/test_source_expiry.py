import unittest
import threading
from unittest.mock import Mock

import cloudpickle

from kafi.helpers import decompress
from kafi.streams.topologynode import (
    Cumulative,
    Expiry,
    Hopping,
    Session,
    Sliding,
    Tumbling,
)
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
            expiry=Expiry(ts_fun, lambda ts: ts + 5),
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

    def test_sources_are_processed_in_input_dictionary_order(self):
        ts_fun = lambda record: record["ts"]
        expiry_source = Tn.source(
            "expiry",
            expiry=Expiry(ts_fun, lambda ts: ts + 10),
        )
        lookup_source = Tn.source("lookup")
        expiry_source.to_zSet(Tn._from_records)
        lookup_source.to_zSet(Tn._from_records)
        merged = expiry_source.map(lambda record: ("expiry", record)).merge(
            lookup_source.map(lambda record: ("lookup", record))
        )
        topology = Tn.build(merged.sink("sink"))

        pushed_node_ids = []
        evaluator_push = topology._evaluator.push

        def record_push(node_id, zset):
            pushed_node_ids.append(node_id)
            return evaluator_push(node_id, zset)

        topology._evaluator.push = record_push
        topology.process({
            "lookup": [({"ts": 1}, 1)],
            "expiry": [({"ts": 1}, 1), ({"ts": 25}, 1)],
        })

        source_nodes = topology.get_source_nodes()
        self.assertEqual(
            pushed_node_ids,
            [source_nodes["lookup"]._output_nodeId,
             source_nodes["expiry"]._output_nodeId,
             source_nodes["expiry"]._output_nodeId],
        )

    def test_window_classes(self):
        ts_fun = lambda record: record["ts"]
        self.assertEqual(Hopping(ts_fun, 10, 5).window_kind, "aligned")

    def test_group_by_agg_window_uses_upstream_window_configuration(self):
        ts_fun = lambda record: record["ts"]
        key_fun = lambda record: record["key"]
        agg_fun = lambda agg, record: agg + record["value"]
        project_fun = lambda key, agg: {"key": key, "value": agg}
        trigger_project_fun = lambda window: window
        cases = (
            (Tumbling(ts_fun, 10), "group_by_agg_tumbling", (10,)),
            (Hopping(ts_fun, 10, 5), "group_by_agg_hopping", (10, 5)),
            (Cumulative(ts_fun, 20, 5), "group_by_agg_cumulative", (20, 5)),
            (Sliding(ts_fun, 10), "group_by_agg_sliding", (10,)),
            (Session(ts_fun, 7), "group_by_agg_session", (7,)),
        )

        for expiry, method_name, window_args in cases:
            with self.subTest(window=type(expiry).__name__):
                source = Tn.source("records", expiry=expiry)
                expected = object()
                operator = Mock(return_value=expected)
                setattr(source, method_name, operator)

                result = source.group_by_agg_window(
                    ts_fun,
                    key_fun,
                    agg_fun,
                    0,
                    project_fun,
                    trigger_project_fun=trigger_project_fun,
                    trigger_positive_only_bool=False,
                )

                self.assertIs(result, expected)
                self.assertEqual(
                    operator.call_args.args,
                    (ts_fun, *window_args, key_fun, agg_fun, 0, project_fun),
                )
                self.assertEqual(
                    operator.call_args.kwargs,
                    {
                        "trigger_project_fun": trigger_project_fun,
                        "trigger_positive_only_bool": False,
                    },
                )

    def test_group_by_agg_window_requires_one_upstream_window(self):
        ts_fun = lambda record: record["ts"]
        key_fun = lambda record: record["key"]
        agg_fun = lambda agg, record: agg
        project_fun = lambda key, agg: (key, agg)
        plain_source = Tn.source("plain")
        window_source = Tn.source("window", expiry=Tumbling(ts_fun, 10))
        another_window_source = Tn.source("another_window", expiry=Sliding(ts_fun, 10))

        with self.assertRaisesRegex(ValueError, "requires one upstream window"):
            plain_source.group_by_agg_window(
                ts_fun, key_fun, agg_fun, 0, project_fun
            )

        with self.assertRaisesRegex(ValueError, "is ambiguous"):
            window_source.merge(another_window_source).group_by_agg_window(
                ts_fun, key_fun, agg_fun, 0, project_fun
            )

    def test_streams_source_keeps_storage_config_on_raw_source(self):
        storage = Mock()
        ts_fun = lambda record: record["ts"]
        source = Streams.source(
            storage,
            "records",
            topic_str="records-topic",
            expiry=Expiry(ts_fun, lambda ts: ts + 5),
            filler_fun=lambda ts: {"ts": ts, "value": None},
            auto_offset_reset="earliest",
        )

        source_node = source.get_source_nodes()["records"]
        self.assertIs(source_node._topic_dict["storage"], storage)
        self.assertEqual(source_node._topic_dict["topic"], "records-topic")
        self.assertEqual(source_node._topic_dict["kwargs"], {"auto_offset_reset": "earliest"})

    def test_streams_source_order_controls_consume_order(self):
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

        storage = Storage()
        customers = Streams.source(storage, "customers")
        orders = Streams.source(storage, "orders")
        topology = Tn.build(customers.map(lambda record: record).merge(
            orders.map(lambda record: record)
        ).sink_fun(lambda records: None, "sink"))
        for order in (["customers"], ["customers", "customers"], ["unknown", "orders"]):
            with self.subTest(order=order), self.assertRaises(ValueError):
                topology.source_order(order)
        topology.source_order(["customers", "orders"])
        stop_event = threading.Event()
        Streams.streams_fun(
            topology,
            {"sink": (lambda records: None, lambda: None)},
            stop_event=stop_event,
            step_fun=lambda _topology, _offsets: stop_event.set(),
        )

        self.assertEqual(consumed_topics, ["customers", "orders"])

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
            expiry=Expiry(ts_fun, lambda ts: ts + 10),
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
