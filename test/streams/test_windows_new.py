"""Tests for source expiry and DBSP time-window processing.

The suite is organized from source behavior, through window selection and
assignment, to the processing semantics of each window type.
"""

import threading
import unittest
from unittest.mock import Mock

import cloudpickle

from kafi.helpers import decompress
from kafi.streams.streams import Streams
from kafi.streams.topologynode import (
    Cumulative,
    Expiry,
    Hopping,
    Session,
    Sliding,
    Tumbling,
)
from kafi.streams.topologynode import TopologyNode as Tn


class WindowTestCase(unittest.TestCase):
    """Shared records and topology builders for window behavior tests."""

    def setUp(self):
        self.order_source_str = "orders"
        self.sink_str = "sink"

    def _order(self, order_id, customer_id, price, ts):
        return {"value": {"order_id": order_id, "customer_id": customer_id, "price": price, "ts": ts}}

    def _agg(self, customer_id, orders, total_price, last_ts, window_end):
        return {
            "customer_id": customer_id,
            "orders": orders,
            "total_price": total_price,
            "last_ts": last_ts,
            "window_end": window_end,
        }

    def get_topology_window(
        self,
        window,
        filler_customer_id=0,
        filler_price=0,
        keep_order_id=True,
        include_window_stats=True,
    ):
        """Build the common source -> aggregate-window -> sink test topology."""
        source = Tn.source(
            self.order_source_str,
            expiry=window,
            filler_fun=lambda ts: self._order("", filler_customer_id, filler_price, ts),
        )
        source.to_zSet(Tn.from_records)

        def project_order(record):
            value = record["value"]
            projected = {
                "customer_id": value["customer_id"],
                "price": value["price"],
                "ts": value["ts"],
            }
            if keep_order_id:
                projected["order_id"] = value["order_id"]
            return projected

        orders = source.map(project_order).distinct()

        def aggregate(agg, record):
            total_price = agg["total_price"] + record["price"]
            if not include_window_stats:
                return {"total_price": total_price}
            return {
                "orders": agg["orders"] + 1,
                "total_price": total_price,
                "last_ts": max(agg["last_ts"], record["ts"]),
            }

        def project(customer_id, agg):
            if not include_window_stats:
                return {"customer_id": customer_id, "total_price": agg["total_price"]}
            return {
                "customer_id": customer_id,
                "orders": agg["orders"],
                "total_price": agg["total_price"],
                "last_ts": agg["last_ts"],
            }

        grouped = orders.group_by_agg_window(
            ts_fun=lambda record: record["ts"],
            key_fun=lambda record: record["customer_id"],
            agg_fun=aggregate,
            agg_initial_any={"orders": 0, "total_price": 0, "last_ts": 0},
            project_fun=project,
            trigger_positive_only_bool=False,
        )
        topology = Tn.build(grouped.sink(self.sink_str))
        topology.from_zSet(Tn._to_records)
        return topology

    def get_topology_tumbling(self, ts_fun, size_int, lateness_int):
        return self.get_topology_window(Tumbling(ts_fun, size_int, lateness_int))

    def get_topology_hopping(self, ts_fun, size_int, hop_int, lateness_int):
        return self.get_topology_window(Hopping(ts_fun, size_int, hop_int, lateness_int))

    def get_topology_cumulative(self, ts_fun, size_int, step_int, lateness_int):
        return self.get_topology_window(Cumulative(ts_fun, size_int, step_int, lateness_int))

    def get_topology_sliding(self, ts_fun, size_int, lateness_int):
        return self.get_topology_window(
            Sliding(ts_fun, size_int, lateness_int),
            filler_customer_id="__filler__",
            filler_price=1,
            keep_order_id=False,
            include_window_stats=False,
        )

    def get_topology_session(self, ts_fun, gap_int, max_session_int, lateness_int):
        return self.get_topology_window(
            Session(ts_fun, gap_int, max_session_int, lateness_int),
            filler_customer_id="__filler__",
            filler_price=1,
            keep_order_id=False,
            include_window_stats=False,
        )

    def get_topology_expiry_only(self, ts_fun, expiry_int):
        """Build a source -> expiry -> sink topology without a window aggregate."""
        source = Tn.source(
            self.order_source_str,
            expiry=Expiry(ts_fun, lambda ts: ts + expiry_int),
        )
        source.to_zSet(Tn.from_records)
        topology = Tn.build(source.sink(self.sink_str))
        topology.from_zSet(Tn._to_records)
        return topology

    def process(self, topology, records):
        """Submit one batch through the topology's source processing path."""
        return topology.process({self.order_source_str: records})[self.sink_str]

    def assert_output(self, actual, expected):
        def sort_key(record_weight):
            record, weight = record_weight
            return (record.get("window_end", 0), repr(record.get("customer_id", 0)), weight)

        self.assertEqual(sorted(actual, key=sort_key), sorted(expected, key=sort_key))


class TestSourceExpiryAndProcessing(WindowTestCase):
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

    def test_expiry_advances_on_later_real_records_without_fillers(self):
        ts_fun = lambda r: r["value"]["ts"]
        source_tn = Tn.source(self.order_source_str)
        source_tn.to_zSet(Tn._from_records)
        sink_tn = source_tn.expire_tumbling(ts_fun, 10).sink(self.sink_str)
        tn = Tn.build(sink_tn)
        tn.from_zSet(Tn._to_records)

        first = self._order("1", 1, 10, 5)
        later = self._order("2", 1, 10, 21)
        first_output = tn.process({self.order_source_str: [(first, 1)]})[self.sink_str]
        later_output = tn.process({self.order_source_str: [(later, 1)]})[self.sink_str]

        self.assertEqual(first_output, [(first, 1)])
        self.assertCountEqual(later_output, [(first, -1), (later, 1)])
        too_late = self._order("3", 1, 10, 5)
        self.assertEqual(
            tn.process({self.order_source_str: [(too_late, 1)]})[self.sink_str],
            [],
        )

    def test_expiry_only_processing_skips_fill_and_ignores_batch_size(self):
        ts_fun = lambda r: r["value"]["ts"]
        records = [self._order(str(ts), 1, ts, ts) for ts in (1, 4, 12, 19, 40, 41)]

        def process_in_batches(batch_size):
            topology = self.get_topology_expiry_only(ts_fun, expiry_int=15)
            output = []
            for start in range(0, len(records), batch_size):
                output.extend(
                    self.process(
                        topology,
                        records[start:start + batch_size],
                    )
                )

            net_weight_by_order_id = {}
            for record, weight in output:
                order_id = record["value"]["order_id"]
                net_weight_by_order_id[order_id] = net_weight_by_order_id.get(order_id, 0) + weight
            return {order_id: weight for order_id, weight in net_weight_by_order_id.items() if weight}

        expected = {"40": 1, "41": 1}
        for batch_size in (1, 2, len(records)):
            with self.subTest(batch_size=batch_size):
                self.assertEqual(process_in_batches(batch_size), expected)

    def test_source_keeps_max_seen_timestamp_when_batch_is_late(self):
        ts_fun = lambda r: r["value"]["ts"]
        tn = self.get_topology_tumbling(ts_fun, 10, 0)

        self.process(tn, [self._order("1", 1, 10, 47)])
        self.process(tn, [self._order("2", 1, 10, 18)])

        self.assertEqual(tn.get_source_nodes()[self.order_source_str].max_seen_ts_int, 47)


class TestWindowDispatch(WindowTestCase):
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


class TestStreamsExpiryIntegration(WindowTestCase):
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


class TestWindowAssignments(WindowTestCase):
    def test_tumbling_assignments_cover_exact_and_negative_boundaries(self):
        assign_fun = Tn._assign_tumbling(size_int=10)
        expected_by_ts = {
            -11: [-10],
            -10: [0],
            -1: [0],
            0: [10],
            9: [10],
            10: [20],
            19: [20],
        }

        for ts, expected in expected_by_ts.items():
            with self.subTest(ts=ts):
                self.assertEqual(assign_fun(ts), expected)

    def test_tumbling_rejects_nonpositive_window_size(self):
        for size_int in (0, -10):
            with self.subTest(size_int=size_int):
                with self.assertRaises(ValueError):
                    Tn._assign_tumbling(size_int)

    def test_sliding_and_session_retention_reject_nonpositive_sizes(self):
        for size_int in (0, -10):
            with self.subTest(size_int=size_int):
                with self.assertRaises(ValueError):
                    Tn._assign_sliding(size_int)
                with self.assertRaises(ValueError):
                    Tn._assign_session(size_int)

    def test_hopping_assignments_cover_overlap_warmup_and_nondivisible_sizes(self):
        assign_fun = Tn._assign_hopping(size_int=10, hop_int=5)
        expected_by_ts = {
            -1: [],
            0: [10],
            4: [10],
            5: [10, 15],
            9: [10, 15],
            10: [15, 20],
            15: [20, 25],
        }
        for ts, expected in expected_by_ts.items():
            with self.subTest(size_int=10, hop_int=5, ts=ts):
                self.assertEqual(assign_fun(ts), expected)

        nondivisible_assign_fun = Tn._assign_hopping(size_int=10, hop_int=6)
        self.assertEqual(nondivisible_assign_fun(0), [])
        self.assertEqual(nondivisible_assign_fun(2), [12])
        self.assertEqual(nondivisible_assign_fun(6), [12])
        self.assertEqual(nondivisible_assign_fun(8), [12, 18])
        self.assertEqual(nondivisible_assign_fun(10), [12, 18])
        self.assertEqual(nondivisible_assign_fun(12), [18])

    def test_hopping_rejects_invalid_size_and_hop(self):
        for size_int, hop_int in ((0, 1), (10, 0), (10, -1), (-10, 5), (5, 10)):
            with self.subTest(size_int=size_int, hop_int=hop_int):
                with self.assertRaises(ValueError):
                    Tn._assign_hopping(size_int, hop_int)

    def test_cumulative_assignments_at_step_and_cycle_boundaries(self):
        assign_fun = Tn._assign_cumulative(size_int=20, step_int=5)
        expected_by_ts = {
            -1: [0],
            0: [5, 10, 15, 20],
            4: [5, 10, 15, 20],
            5: [10, 15, 20],
            19: [20],
            20: [25, 30, 35, 40],
            39: [40],
            40: [45, 50, 55, 60],
        }

        for ts, expected in expected_by_ts.items():
            with self.subTest(ts=ts):
                self.assertEqual(assign_fun(ts), expected)

        single_step_assign_fun = Tn._assign_cumulative(size_int=20, step_int=20)
        self.assertEqual(single_step_assign_fun(0), [20])
        self.assertEqual(single_step_assign_fun(20), [40])

    def test_cumulative_rejects_invalid_size_and_step(self):
        for size_int, step_int in ((0, 5), (20, 0), (20, -5), (-20, 5), (20, 6), (5, 20)):
            with self.subTest(size_int=size_int, step_int=step_int):
                with self.assertRaises(ValueError):
                    Tn._assign_cumulative(size_int, step_int)


class TestTumblingWindows(WindowTestCase):
    def test_tumbling_identical_records_count_once(self):
        ts_fun = lambda r: r["value"]["ts"]
        tn = self.get_topology_tumbling(ts_fun, size_int=10, lateness_int=0)
        repeated = self._order("same", 1, 10, 2)

        actual = self.process(tn, [repeated, repeated, self._order("advance", 2, 1, 20)])

        self.assert_output(actual, [(self._agg(1, 1, 10, 2, 10), 1)])

    def test_tumbling_one_batch_long_pause(self):
        # Testet: Langer Pause-Sprung in Step 1 füllt leere Fenster; Step 2 erzeugt
        # keinen doppelten Filler für [40, 50) und verarbeitet ts=51 sauber.
        ts_fun = lambda r: r["value"]["ts"]
        size_int = 10
        lateness_int = 0
        tn = self.get_topology_tumbling(ts_fun, size_int, lateness_int)

        actual = self.process(tn, [self._order("1", 1, 10, 5), self._order("2", 1, 10, 47)])
        expected = [
            (self._agg(1, 1, 10, 5, 10), 1),
            (self._agg(0, 1, 0, 10, 20), 1),
            (self._agg(0, 1, 0, 20, 30), 1),
            (self._agg(0, 1, 0, 30, 40), 1),
            (self._agg(1, 1, 10, 5, 10), -1),
            (self._agg(0, 1, 0, 10, 20), -1),
            (self._agg(0, 1, 0, 20, 30), -1)
        ]
        self.assert_output(actual, expected)

        actual = self.process(tn, [self._order("3", 1, 10, 51)])
        expected = [
            (self._agg(1, 1, 10, 47, 50), 1),
            (self._agg(0, 1, 0, 30, 40), -1)
        ]
        self.assert_output(actual, expected)

    def test_tumbling_single_event_start(self):
        ts_fun = lambda r: r["value"]["ts"]
        tn = self.get_topology_tumbling(ts_fun, 10, 0)

        actual = self.process(tn, [self._order("1", 1, 10, 5)])

        self.assert_output(actual, [])

    def test_tumbling_out_of_order_same_batch(self):
        ts_fun = lambda r: r["value"]["ts"]
        tn = self.get_topology_tumbling(ts_fun, 10, 0)

        actual = self.process(tn, [
                self._order("1", 2, 20, 25),
                self._order("2", 1, 10, 5),
                self._order("3", 1, 30, 8),
            ])
        expected = [
            (self._agg(1, 2, 40, 8, 10), 1),
            (self._agg(0, 1, 0, 10, 20), 1),
            (self._agg(1, 2, 40, 8, 10), -1)
        ]
        self.assert_output(actual, expected)

    def test_tumbling_exact_window_boundary_no_extra_filler(self):
        ts_fun = lambda r: r["value"]["ts"]
        tn = self.get_topology_tumbling(ts_fun, 10, 0)

        actual = self.process(tn, [self._order("1", 1, 10, 5), self._order("2", 1, 10, 19)])
        expected = [
            (self._agg(1, 1, 10, 5, 10), 1),
        ]
        self.assert_output(actual, expected)

        actual = self.process(tn, [self._order("3", 1, 10, 20), self._order("4", 1, 10, 22)])
        expected = [
            (self._agg(1, 1, 10, 19, 20), 1),
            (self._agg(1, 1, 10, 5, 10), -1),
        ]
        self.assert_output(actual, expected)

    def test_tumbling_empty_batch_returns_empty(self):
        ts_fun = lambda r: r["value"]["ts"]
        tn = self.get_topology_tumbling(ts_fun, 10, 0)

        self.assert_output(self.process(tn, []), [])

    def test_tumbling_late_events_with_lateness_and_duplicates(self):
        ts_fun = lambda r: r["value"]["ts"]
        tn = self.get_topology_tumbling(ts_fun, 10, 15)

        actual = self.process(tn, [self._order("1", 1, 10, 5), self._order("2", 1, 10, 5), self._order("3", 1, 20, 25)])
        expected = [
            (self._agg(1, 2, 20, 5, 10), 1),
            (self._agg(0, 1, 0, 10, 20), 1)
        ]
        self.assert_output(actual, expected)

        actual_late = self.process(tn, [self._order("4", 2, 5, 18), self._order("5", 1, 10, 5), self._order("6", 1, 15, 29)])
        expected_late = [
            (self._agg(1, 3, 30, 5, 10), 1),
            (self._agg(2, 1, 5, 18, 20), 1),
            (self._agg(1, 2, 20, 5, 10), -1),
        ]
        self.assert_output(actual_late, expected_late)

    def test_tumbling_multi_split_and_zero_customer_collision(self):
        ts_fun = lambda r: r["value"]["ts"]
        tn = self.get_topology_tumbling(ts_fun, 10, 0)

        actual = self.process(tn, [self._order("1", 0, 7, 2), self._order("2", 1, 10, 65)])
        expected = [
            (self._agg(0, 1, 7, 2, 10), 1),
            (self._agg(0, 1, 0, 10, 20), 1),
            (self._agg(0, 1, 0, 20, 30), 1),
            (self._agg(0, 1, 0, 30, 40), 1),
            (self._agg(0, 1, 0, 40, 50), 1),
            (self._agg(0, 1, 0, 50, 60), 1),
            (self._agg(0, 1, 7, 2, 10), -1),
            (self._agg(0, 1, 0, 10, 20), -1),
            (self._agg(0, 1, 0, 20, 30), -1),
            (self._agg(0, 1, 0, 30, 40), -1),
            (self._agg(0, 1, 0, 40, 50), -1)
        ]
        self.assert_output(actual, expected)


class TestHoppingWindows(WindowTestCase):
    def test_hopping_nondivisible_size_works_through_expiry_and_aggregation(self):
        ts_fun = lambda r: r["value"]["ts"]
        tn = self.get_topology_hopping(ts_fun, size_int=10, hop_int=6, lateness_int=0)

        self.process(tn, [self._order("1", 1, 10, 6)])
        actual = self.process(tn, [self._order("2", 2, 10, 20)])

        self.assert_output(actual, [
            (self._agg(1, 1, 10, 6, 12), 1),
            (self._agg(0, 1, 0, 12, 18), 1),
        ])

    def test_hopping_previous_event_prevents_redundant_fillers_across_batches(self):
        ts_fun = lambda r: r["value"]["ts"]
        tn = self.get_topology_hopping(ts_fun, size_int=10, hop_int=5, lateness_int=0)

        self.process(tn, [self._order("1", 1, 10, 10)])
        actual = self.process(tn, [self._order("2", 1, 10, 22)])

        self.assert_output(actual, [
            (self._agg(1, 1, 10, 10, 15), 1),
            (self._agg(1, 1, 10, 10, 20), 1),
        ])

    def test_hopping_expiry_ignores_event_after_retention(self):
        ts_fun = lambda r: r["value"]["ts"]
        source_tn = Tn.source(self.order_source_str)
        source_tn.to_zSet(Tn._from_records)
        sink_tn = source_tn.expire_hopping(ts_fun, size_int=10, hop_int=5).sink(self.sink_str)
        tn = Tn.build(sink_tn)
        tn.from_zSet(Tn._to_records)

        first = self._order("1", 1, 10, 12)
        advance = self._order("2", 1, 10, 31)
        self.assertEqual(
            tn.process({self.order_source_str: [(first, 1)]})[self.sink_str],
            [(first, 1)],
        )
        self.assertCountEqual(
            tn.process({self.order_source_str: [(advance, 1)]})[self.sink_str],
            [(first, -1), (advance, 1)],
        )
        self.assertEqual(
            tn.process({self.order_source_str: [(first, 1)]})[self.sink_str],
            [],
        )

    def test_hopping_warm_up_below_size_no_output(self):
        # Randfall: ts < size_int liefert in _assign_hopping [] -> kein Trigger/Filler-Leck.
        ts_fun = lambda r: r["value"]["ts"]
        tn = self.get_topology_hopping(ts_fun, 10, 5, 0)
        actual = self.process(tn, [self._order("1", 1, 10, 4)])
        self.assert_output(actual, [])

    def test_hopping_overlap_single_event_no_redundant_fillers(self):
        # Randfall: Ein Event deckt mehrere überlappende Hops ab; nur echte Lücken werden gefüllt.
        ts_fun = lambda r: r["value"]["ts"]
        tn = self.get_topology_hopping(ts_fun, 10, 5, 0)
        actual = self.process(tn, [self._order("1", 1, 10, 12), self._order("2", 1, 20, 22)])
        expected = [
            (self._agg(1, 1, 10, 12, 15), 1),
            (self._agg(1, 1, 10, 12, 20), 1),
        ]
        self.assert_output(actual, expected)

    def test_hopping_exact_hop_boundary_no_extra_filler(self):
        # Randfall: Folge-Batch startet exakt auf einer Hop-Grenze (15).
        ts_fun = lambda r: r["value"]["ts"]
        tn = self.get_topology_hopping(ts_fun, 10, 5, 0)
        self.process(tn, [self._order("1", 1, 10, 10)])
        actual = self.process(tn, [self._order("2", 1, 5, 15)])
        expected = [(self._agg(1, 1, 10, 10, 15), 1)]
        self.assert_output(actual, expected)

    def test_hopping_late_event_fanout_with_lateness(self):
        # Randfall: Late Event trifft mehrere Hops innerhalb lateness_int inkl. Retractions.
        ts_fun = lambda r: r["value"]["ts"]
        tn = self.get_topology_hopping(ts_fun, 10, 5, 15)
        self.process(tn, [self._order("1", 1, 10, 12), self._order("2", 1, 20, 27)])
        actual = self.process(tn, [self._order("3", 1, 5, 13)])
        expected = [
            (self._agg(1, 2, 15, 13, 15), 1),
            (self._agg(1, 1, 10, 12, 15), -1),
            (self._agg(1, 2, 15, 13, 20), 1),
            (self._agg(1, 1, 10, 12, 20), -1),
        ]
        self.assert_output(actual, expected)

    def test_hopping_long_pause_multi_split(self):
        # Großer Sprung: feste Event-Zeit-Splits plus Hop-Filler, ohne doppelte Retractions.
        ts_fun = lambda r: r["value"]["ts"]
        tn = self.get_topology_hopping(ts_fun, 10, 5, 0)
        actual = self.process(tn, [self._order("1", 1, 10, 10), self._order("2", 1, 10, 55)])
        self.assertTrue(any(w == 1 and r["window_end"] == 15 for r, w in actual))


class TestCumulativeWindows(WindowTestCase):
    def test_cumulative_prior_event_covers_all_its_future_steps(self):
        ts_fun = lambda r: r["value"]["ts"]
        tn = self.get_topology_cumulative(ts_fun, size_int=20, step_int=5, lateness_int=0)

        self.process(tn, [self._order("1", 1, 10, 2)])
        actual = self.process(tn, [self._order("2", 1, 10, 22)])

        self.assert_output(actual, [
            (self._agg(1, 1, 10, 2, 5), 1),
            (self._agg(1, 1, 10, 2, 10), 1),
            (self._agg(1, 1, 10, 2, 15), 1),
            (self._agg(1, 1, 10, 2, 20), 1),
        ])

    def test_cumulative_empty_batch_does_not_advance_time(self):
        ts_fun = lambda r: r["value"]["ts"]
        tn = self.get_topology_cumulative(ts_fun, size_int=20, step_int=5, lateness_int=0)

        self.assert_output(self.process(tn, []), [])
        self.assertIsNone(tn.get_source_nodes()[self.order_source_str].max_seen_ts_int)

    def test_cumulative_long_gap_fills_only_uncovered_steps(self):
        ts_fun = lambda r: r["value"]["ts"]
        tn = self.get_topology_cumulative(ts_fun, size_int=20, step_int=5, lateness_int=0)

        actual = self.process(tn, [self._order("1", 1, 10, 2), self._order("2", 1, 10, 37)])

        expected = [
            (self._agg(1, 1, 10, 2, 5), 1),
            (self._agg(1, 1, 10, 2, 10), 1),
            (self._agg(1, 1, 10, 2, 15), 1),
            (self._agg(1, 1, 10, 2, 20), 1),
            (self._agg(0, 1, 0, 20, 25), 1),
            (self._agg(0, 1, 0, 20, 30), 1),
            (self._agg(0, 1, 0, 20, 35), 1),
        ]
        self.assert_output(actual, expected)

    def test_cumulative_identical_records_count_once(self):
        ts_fun = lambda r: r["value"]["ts"]
        tn = self.get_topology_cumulative(ts_fun, size_int=20, step_int=5, lateness_int=0)
        repeated = self._order("same", 1, 10, 2)

        actual = self.process(tn, [repeated, repeated, self._order("advance", 2, 1, 22)])

        self.assert_output(actual, [
            (self._agg(1, 1, 10, 2, 5), 1),
            (self._agg(1, 1, 10, 2, 10), 1),
            (self._agg(1, 1, 10, 2, 15), 1),
            (self._agg(1, 1, 10, 2, 20), 1),
        ])

    def test_cumulative_multi_cycle_gap_splits_without_duplicate_retractions(self):
        ts_fun = lambda r: r["value"]["ts"]
        tn = self.get_topology_cumulative(ts_fun, size_int=20, step_int=5, lateness_int=0)

        actual = self.process(tn, [self._order("1", 1, 10, 2), self._order("2", 1, 10, 85)])

        for window_end in (5, 10, 15, 20):
            with self.subTest(window_end=window_end):
                weights = [
                    weight for record, weight in actual
                    if record["customer_id"] == 1 and record["window_end"] == window_end
                ]
                self.assertCountEqual(weights, [1, -1])

    def test_cumulative_late_event_corrects_every_retained_step(self):
        ts_fun = lambda r: r["value"]["ts"]
        tn = self.get_topology_cumulative(ts_fun, size_int=20, step_int=5, lateness_int=15)

        self.process(tn, [self._order("1", 1, 10, 2)])
        self.process(tn, [self._order("2", 1, 10, 25)])
        actual = self.process(tn, [self._order("3", 1, 5, 4)])

        expected = [
            (self._agg(1, 2, 15, 4, 5), 1),
            (self._agg(1, 2, 15, 4, 10), 1),
            (self._agg(1, 2, 15, 4, 15), 1),
            (self._agg(1, 2, 15, 4, 20), 1),
            (self._agg(1, 1, 10, 2, 5), -1),
            (self._agg(1, 1, 10, 2, 10), -1),
            (self._agg(1, 1, 10, 2, 15), -1),
            (self._agg(1, 1, 10, 2, 20), -1),
        ]
        self.assert_output(actual, expected)

    def test_cumulative_event_after_expiry_is_ignored(self):
        ts_fun = lambda r: r["value"]["ts"]
        tn = self.get_topology_cumulative(ts_fun, size_int=20, step_int=5, lateness_int=15)

        self.process(tn, [self._order("1", 1, 10, 2)])
        self.process(tn, [self._order("2", 1, 25, 25)])
        self.process(tn, [self._order("3", 2, 30, 56)])
        actual = self.process(tn, [self._order("4", 1, 999, 4)])

        self.assert_output(actual, [])


class TestSlidingAndSessionWindows(WindowTestCase):
    def test_sliding_filler_is_emitted_under_its_record_key(self):
        ts_fun = lambda r: r["value"]["ts"]
        topology = self.get_topology_sliding(ts_fun, size_int=10, lateness_int=0)

        self.process(topology, [self._order("first", 1, 10, 1)])
        output = self.process(topology, [self._order("later", 2, 10, 12)])

        self.assertIn(
            ({"customer_id": "__filler__", "total_price": 1, "window_end": 21}, 1),
            output,
        )

    def test_sliding_fill_closes_reached_windows_independent_of_batch_size(self):
        ts_fun = lambda r: r["value"]["ts"]
        records = [self._order(str(ts), ts, 10, ts) for ts in (1, 4, 12, 19, 40, 41)]

        def process_in_batches(batch_size):
            topology = self.get_topology_sliding(ts_fun, size_int=10, lateness_int=0)
            output = []
            for start in range(0, len(records), batch_size):
                output.extend(
                    self.process(
                        topology,
                        records[start:start + batch_size],
                    )
                )

            net_weight_by_record = {}
            for record, weight in output:
                key = tuple(
                    record[field]
                    for field in ("customer_id", "total_price", "window_end")
                )
                net_weight_by_record[key] = net_weight_by_record.get(key, 0) + weight
            return {key: weight for key, weight in net_weight_by_record.items() if weight}

        expected = {(40, 10, 50): 1, (41, 10, 51): 1}
        for batch_size in (1, 2, len(records)):
            with self.subTest(batch_size=batch_size):
                self.assertEqual(process_in_batches(batch_size), expected)

    def test_session_fill_closes_gapped_sessions_independent_of_batch_size(self):
        ts_fun = lambda r: r["value"]["ts"]
        records = [
            self._order(str(ts), customer_id, ts, ts)
            for ts, customer_id in ((1, 1), (4, 1), (12, 2), (19, 3), (40, 4), (41, 4))
        ]

        def process_in_batches(batch_size):
            topology = self.get_topology_session(
                ts_fun,
                gap_int=5,
                max_session_int=100,
                lateness_int=0,
            )
            output = []
            for start in range(0, len(records), batch_size):
                output.extend(
                    self.process(
                        topology,
                        records[start:start + batch_size],
                    )
                )
            net_weight_by_window = {}
            for record, weight in output:
                key = tuple(
                    record[field]
                    for field in ("customer_id", "total_price", "window_end")
                )
                net_weight_by_window[key] = net_weight_by_window.get(key, 0) + weight
            return {key: weight for key, weight in net_weight_by_window.items() if weight}

        expected = {
            (1, 5, 9): 1,
            (2, 12, 17): 1,
            (3, 19, 24): 1,
            ("__filler__", 3, 22): 1,
            ("__filler__", 1, 29): 1,
        }
        for batch_size in (1, 2, len(records)):
            with self.subTest(batch_size=batch_size):
                self.assertEqual(process_in_batches(batch_size), expected)

    def test_session_event_on_gap_boundary_stays_in_the_session(self):
        ts_fun = lambda r: r["value"]["ts"]
        records = [
            self._order("first", 1, 1, 1),
            self._order("boundary", 1, 6, 6),
            self._order("advance", 2, 12, 12),
        ]

        for batch_size in (1, 2, len(records)):
            with self.subTest(batch_size=batch_size):
                topology = self.get_topology_session(ts_fun, 5, 100, 0)
                output = []
                for start in range(0, len(records), batch_size):
                    output.extend(
                        self.process(
                            topology,
                            records[start:start + batch_size],
                        )
                    )
                self.assertEqual(
                    {(record["customer_id"], record["window_end"]): weight
                     for record, weight in output if weight > 0},
                    {(1, 11): 1},
                )

    def test_sliding_fill_schedule_does_not_depend_on_lateness(self):
        ts_fun = lambda r: r["value"]["ts"]
        records = [self._order(str(ts), ts, 10, ts) for ts in (1, 4, 12, 19)]
        pending_by_lateness = []

        for lateness in (0, 100):
            topology = self.get_topology_sliding(ts_fun, size_int=10, lateness_int=lateness)
            for record in records:
                self.process(topology, [record])
            source = topology.get_source_nodes()[self.order_source_str]
            pending_by_lateness.append(set(source._pending_window_ends))

        self.assertEqual(pending_by_lateness, [{22, 29}, {22, 29}])

    def test_sliding_and_session_lateness_only_changes_late_record_acceptance(self):
        ts_fun = lambda r: r["value"]["ts"]
        prior_records = [
            self._order(str(ts), customer_id, ts, ts)
            for ts, customer_id in ((1, 1), (20, 2), (41, 3))
        ]
        late_record = self._order("late", 99, 99, 12)

        for window_type in ("sliding", "session"):
            accepted_by_lateness = []
            fill_state_by_lateness = []
            for lateness in (0, 30):
                if window_type == "sliding":
                    topology = self.get_topology_sliding(ts_fun, 10, lateness)
                    process = lambda batch: self.process(topology, batch)
                else:
                    topology = self.get_topology_session(ts_fun, 5, 10, lateness)
                    process = lambda batch: self.process(topology, batch)

                for record in prior_records:
                    process([record])
                source = topology.get_source_nodes()[self.order_source_str]
                fill_state_by_lateness.append(set(source._pending_window_ends))
                late_output = process([late_record])
                accepted_by_lateness.append(
                    any(record["customer_id"] == 99 and weight > 0 for record, weight in late_output)
                )

            with self.subTest(window_type=window_type):
                self.assertEqual(accepted_by_lateness, [False, True])
                self.assertEqual(fill_state_by_lateness[0], fill_state_by_lateness[1])
