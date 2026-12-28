"""Exercise DBSP expiry and time-window operators with batched source records.

Each topology call receives one batch, and calls are applied in arrival order.
Records within a batch are one unordered delta and are sorted here only to make
filler generation deterministic. Window tests use neutral fillers to represent
uncovered windows. A topology that only uses expiry needs no window fillers:
later real timestamps advance its event-time maximum.

The helper's internal split interval is fixed and does not depend on allowed
lateness. The topology uses allowed lateness to decide how long late records
can still affect retained state; call order remains significant. Fillers are
added only for uncovered windows visible in the current event-time range, so
their number may vary with the outer batch boundaries.
"""

import unittest

from kafi.streams.topologynode import TopologyNode as Tn

def fill_empty_windows(records, start_ts, end_ts, ts_fun, assign_fun, step, filler_fun):
    """Fill uncovered window ends between the start and this batch's max time.

    A filler is timestamped at the beginning of its window. Updating coverage
    after each filler matters for hopping windows, where one record may cover
    several overlapping windows.
    """
    records = list(records)
    covered_ends = {
        window_end
        for record in records
        for window_end in assign_fun(ts_fun(record))
    }

    first_end = (start_ts // step + 1) * step
    for window_end in range(first_end, end_ts, step):
        if window_end not in covered_ends:
            filler = filler_fun(window_end - step)
            records.append(filler)
            covered_ends.update(assign_fun(ts_fun(filler)))

    return sorted(records, key=ts_fun)


def split_by_time_gap(records, ts_fun, max_time_gap, anchor_ts=None):
    """Split sorted records after a fixed amount of event-time progress.

    This limits the event-time span processed at once; it does not limit the
    number of records in a batch. ``anchor_ts`` starts at the previous call's
    max timestamp and advances to the last record in each emitted batch.
    """
    batches = []
    batch = []

    for record in records:
        ts = ts_fun(record)
        if batch and ts - anchor_ts >= max_time_gap:
            batches.append(batch)
            anchor_ts = ts_fun(batch[-1])
            batch = []
        if anchor_ts is None:
            anchor_ts = ts
        batch.append(record)

    if batch:
        batches.append(batch)
    return batches

class TestWindowsFillSplit(unittest.TestCase):
    def setUp(self):
        self.order_source_str = "orders"
        self.sink_str = "sink"
        # Highest timestamp observed across calls; late input must not move it back.
        self.max_ts_int = None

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

    def get_topology_tumbling(self, ts_fun, size_int, allowed_lateness_int):
        order_source_tn = Tn.source(self.order_source_str)
        order_source_tn.to_zSet(Tn._from_records)
        order_tn = (
            order_source_tn
            .expire_tumbling(ts_fun, size_int, allowed_lateness_int)
            .map(lambda r: {"order_id": r["value"]["order_id"],
                            "customer_id": r["value"]["customer_id"],
                            "price": r["value"]["price"],
                            "ts": r["value"]["ts"]})
            .distinct()
        )
        sink_tn = order_tn.group_by_agg_tumbling(
            ts_fun=lambda r: r["ts"],
            size_int=size_int,
            key_fun=lambda r: r["customer_id"],
            agg_fun=lambda agg_r, r: {"orders": agg_r["orders"] + 1,
                                      "total_price": agg_r["total_price"] + r["price"],
                                      "last_ts": max(agg_r["last_ts"], r["ts"])},
            agg_initial_any={"orders": 0, "total_price": 0, "last_ts": 0},
            project_fun=lambda key_any, agg_r: {"customer_id": key_any,
                                                "orders": agg_r["orders"],
                                                "total_price": agg_r["total_price"],
                                                "last_ts": agg_r["last_ts"]},
            trigger_positive_only_bool=False
        ).sink(self.sink_str)
        tn = Tn.build(sink_tn)
        tn.from_zSet(Tn._to_records)
        return tn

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

    def test_process_helper_keeps_max_timestamp_when_batch_is_late(self):
        ts_fun = lambda r: r["value"]["ts"]
        tn = self.get_topology_tumbling(ts_fun, 10, 0)

        self.process(tn, [self._order("1", 1, 10, 47)], ts_fun, 10, 0)
        self.process(tn, [self._order("2", 1, 10, 18)], ts_fun, 10, 0)

        self.assertEqual(self.max_ts_int, 47)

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

    def test_tumbling_identical_records_count_once(self):
        ts_fun = lambda r: r["value"]["ts"]
        tn = self.get_topology_tumbling(ts_fun, size_int=10, allowed_lateness_int=0)
        repeated = self._order("same", 1, 10, 2)

        actual = self.process(
            tn,
            [repeated, repeated, self._order("advance", 2, 1, 20)],
            ts_fun,
            10,
            0,
        )

        self.assert_output(actual, [(self._agg(1, 1, 10, 2, 10), 1)])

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

    def test_hopping_nondivisible_size_works_through_expiry_and_aggregation(self):
        ts_fun = lambda r: r["value"]["ts"]
        tn = self.get_topology_hopping(ts_fun, size_int=10, hop_int=6, allowed_lateness_int=0)

        self.process_hopping(tn, [self._order("1", 1, 10, 6)], ts_fun, 10, 6, 0)
        actual = self.process_hopping(tn, [self._order("2", 2, 10, 20)], ts_fun, 10, 6, 0)

        self.assert_output(actual, [
            (self._agg(1, 1, 10, 6, 12), 1),
            (self._agg(0, 1, 0, 12, 18), 1),
        ])

    def test_hopping_previous_event_prevents_redundant_fillers_across_batches(self):
        ts_fun = lambda r: r["value"]["ts"]
        tn = self.get_topology_hopping(ts_fun, size_int=10, hop_int=5, allowed_lateness_int=0)

        self.process_hopping(tn, [self._order("1", 1, 10, 10)], ts_fun, 10, 5, 0)
        actual = self.process_hopping(tn, [self._order("2", 1, 10, 22)], ts_fun, 10, 5, 0)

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

    def test_time_gap_split_handles_empty_input_and_exact_threshold(self):
        ts_fun = lambda r: r["ts"]
        records = [{"ts": ts} for ts in (1, 9, 10, 11, 20)]

        self.assertEqual(split_by_time_gap([], ts_fun, max_time_gap=10), [])
        self.assertEqual(
            split_by_time_gap(records, ts_fun, max_time_gap=10, anchor_ts=0),
            [[{"ts": 1}, {"ts": 9}], [{"ts": 10}, {"ts": 11}], [{"ts": 20}]],
        )

    def test_cumulative_prior_event_covers_all_its_future_steps(self):
        ts_fun = lambda r: r["value"]["ts"]
        tn = self.get_topology_cumulative(ts_fun, size_int=20, step_int=5, allowed_lateness_int=0)

        self.process_cumulative(tn, [self._order("1", 1, 10, 2)], ts_fun, 20, 5, 0)
        actual = self.process_cumulative(tn, [self._order("2", 1, 10, 22)], ts_fun, 20, 5, 0)

        self.assert_output(actual, [
            (self._agg(1, 1, 10, 2, 5), 1),
            (self._agg(1, 1, 10, 2, 10), 1),
            (self._agg(1, 1, 10, 2, 15), 1),
            (self._agg(1, 1, 10, 2, 20), 1),
        ])

    def test_cumulative_empty_batch_does_not_advance_time(self):
        ts_fun = lambda r: r["value"]["ts"]
        tn = self.get_topology_cumulative(ts_fun, size_int=20, step_int=5, allowed_lateness_int=0)

        self.assert_output(self.process_cumulative(tn, [], ts_fun, 20, 5, 0), [])
        self.assertIsNone(self.max_ts_int)

    def test_cumulative_long_gap_fills_only_uncovered_steps(self):
        ts_fun = lambda r: r["value"]["ts"]
        tn = self.get_topology_cumulative(ts_fun, size_int=20, step_int=5, allowed_lateness_int=0)

        actual = self.process_cumulative(
            tn,
            [self._order("1", 1, 10, 2), self._order("2", 1, 10, 37)],
            ts_fun,
            20,
            5,
            0,
        )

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
        tn = self.get_topology_cumulative(ts_fun, size_int=20, step_int=5, allowed_lateness_int=0)
        repeated = self._order("same", 1, 10, 2)

        actual = self.process_cumulative(
            tn,
            [repeated, repeated, self._order("advance", 2, 1, 22)],
            ts_fun,
            20,
            5,
            0,
        )

        self.assert_output(actual, [
            (self._agg(1, 1, 10, 2, 5), 1),
            (self._agg(1, 1, 10, 2, 10), 1),
            (self._agg(1, 1, 10, 2, 15), 1),
            (self._agg(1, 1, 10, 2, 20), 1),
        ])

    def test_cumulative_multi_cycle_gap_splits_without_duplicate_retractions(self):
        ts_fun = lambda r: r["value"]["ts"]
        tn = self.get_topology_cumulative(ts_fun, size_int=20, step_int=5, allowed_lateness_int=0)

        actual = self.process_cumulative(
            tn,
            [self._order("1", 1, 10, 2), self._order("2", 1, 10, 85)],
            ts_fun,
            20,
            5,
            0,
        )

        for window_end in (5, 10, 15, 20):
            with self.subTest(window_end=window_end):
                weights = [
                    weight for record, weight in actual
                    if record["customer_id"] == 1 and record["window_end"] == window_end
                ]
                self.assertCountEqual(weights, [1, -1])

    def test_cumulative_late_event_corrects_every_retained_step(self):
        ts_fun = lambda r: r["value"]["ts"]
        tn = self.get_topology_cumulative(ts_fun, size_int=20, step_int=5, allowed_lateness_int=15)

        self.process_cumulative(tn, [self._order("1", 1, 10, 2)], ts_fun, 20, 5, 15)
        self.process_cumulative(tn, [self._order("2", 1, 10, 25)], ts_fun, 20, 5, 15)
        actual = self.process_cumulative(tn, [self._order("3", 1, 5, 4)], ts_fun, 20, 5, 15)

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
        tn = self.get_topology_cumulative(ts_fun, size_int=20, step_int=5, allowed_lateness_int=15)

        self.process_cumulative(tn, [self._order("1", 1, 10, 2)], ts_fun, 20, 5, 15)
        self.process_cumulative(tn, [self._order("2", 1, 25, 25)], ts_fun, 20, 5, 15)
        self.process_cumulative(tn, [self._order("3", 2, 30, 56)], ts_fun, 20, 5, 15)
        actual = self.process_cumulative(tn, [self._order("4", 1, 999, 4)], ts_fun, 20, 5, 15)

        self.assert_output(actual, [])


    def test_tumbling_one_batch_long_pause(self):
        # Testet: Langer Pause-Sprung in Step 1 füllt leere Fenster; Step 2 erzeugt
        # keinen doppelten Filler für [40, 50) und verarbeitet ts=51 sauber.
        ts_fun = lambda r: r["value"]["ts"]
        size_int = 10
        allowed_lateness_int = 0
        tn = self.get_topology_tumbling(ts_fun, size_int, allowed_lateness_int)

        actual = self.process(
            tn,
            [self._order("1", 1, 10, 5), self._order("2", 1, 10, 47)],
            ts_fun,
            size_int,
            allowed_lateness_int,
        )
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

        actual = self.process(
            tn,
            [self._order("3", 1, 10, 51)],
            ts_fun,
            size_int,
            allowed_lateness_int,
        )
        expected = [
            (self._agg(1, 1, 10, 47, 50), 1),
            (self._agg(0, 1, 0, 30, 40), -1)
        ]
        self.assert_output(actual, expected)

    def test_tumbling_single_event_start(self):
        ts_fun = lambda r: r["value"]["ts"]
        tn = self.get_topology_tumbling(ts_fun, 10, 0)

        actual = self.process(tn, [self._order("1", 1, 10, 5)], ts_fun, 10, 0)

        self.assert_output(actual, [])

    def test_tumbling_out_of_order_same_batch(self):
        ts_fun = lambda r: r["value"]["ts"]
        tn = self.get_topology_tumbling(ts_fun, 10, 0)

        actual = self.process(
            tn,
            [
                self._order("1", 2, 20, 25),
                self._order("2", 1, 10, 5),
                self._order("3", 1, 30, 8),
            ],
            ts_fun,
            10,
            0,
        )
        print(actual)
        expected = [
            (self._agg(1, 2, 40, 8, 10), 1),
            (self._agg(0, 1, 0, 10, 20), 1),
            (self._agg(1, 2, 40, 8, 10), -1)
        ]
        self.assert_output(actual, expected)

    def test_tumbling_exact_window_boundary_no_extra_filler(self):
        ts_fun = lambda r: r["value"]["ts"]
        tn = self.get_topology_tumbling(ts_fun, 10, 0)

        actual = self.process(tn, [self._order("1", 1, 10, 5), self._order("2", 1, 10, 19)], ts_fun, 10, 0)
        expected = [
            (self._agg(1, 1, 10, 5, 10), 1),
        ]
        self.assert_output(actual, expected)
        
        actual = self.process(tn, [self._order("3", 1, 10, 20), self._order("4", 1, 10, 22)], ts_fun, 10, 0)
        expected = [
            (self._agg(1, 1, 10, 19, 20), 1),
            (self._agg(1, 1, 10, 5, 10), -1),
        ]
        self.assert_output(actual, expected)

    def test_tumbling_empty_batch_returns_empty(self):
        ts_fun = lambda r: r["value"]["ts"]
        tn = self.get_topology_tumbling(ts_fun, 10, 0)

        self.assert_output(self.process(tn, [], ts_fun, 10, 0), [])

    def test_tumbling_late_events_with_lateness_and_duplicates(self):
        ts_fun = lambda r: r["value"]["ts"]
        tn = self.get_topology_tumbling(ts_fun, 10, 15)

        actual = self.process(
            tn,
            [self._order("1", 1, 10, 5), self._order("2", 1, 10, 5), self._order("3", 1, 20, 25)],
            ts_fun,
            10,
            15,
        )
        expected = [
            (self._agg(1, 2, 20, 5, 10), 1),
            (self._agg(0, 1, 0, 10, 20), 1)
        ]
        self.assert_output(actual, expected)

        actual_late = self.process(
            tn,
            [self._order("4", 2, 5, 18), self._order("5", 1, 10, 5), self._order("6", 1, 15, 29)],
            ts_fun,
            10,
            15,
        )
        expected_late = [
            (self._agg(1, 3, 30, 5, 10), 1),
            (self._agg(2, 1, 5, 18, 20), 1),
            (self._agg(1, 2, 20, 5, 10), -1),
        ]
        self.assert_output(actual_late, expected_late)

    def test_tumbling_multi_split_and_zero_customer_collision(self):
        ts_fun = lambda r: r["value"]["ts"]
        tn = self.get_topology_tumbling(ts_fun, 10, 0)

        actual = self.process(
            tn,
            [self._order("1", 0, 7, 2), self._order("2", 1, 10, 65)],
            ts_fun,
            10,
            0,
        )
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

    def process(self, tn, r_list, ts_fun, size_int, _allowed_lateness_int):
        # Lateness is configured on the topology, not on this batch schedule.
        return self._process(
            tn,
            r_list,
            ts_fun,
            size_int,
            size_int,
            Tn._assign_tumbling(size_int),
        )

    def assert_output(self, actual_r_w_tuple_list, expected_r_w_tuple_list, print_boolean=False):
        def sort_key(r_w_tuple):
            r, w = r_w_tuple
            return (r.get("window_end", 0), r.get("customer_id", 0), w)
        actual_sorted_r_w_tuple_list = sorted(actual_r_w_tuple_list, key=sort_key)
        if print_boolean:
            for actual_r_w_tuple in actual_sorted_r_w_tuple_list:
                print(actual_r_w_tuple)
        expected_sorted_r_w_tuple_list = sorted(expected_r_w_tuple_list, key=sort_key)
        self.assertEqual(actual_sorted_r_w_tuple_list, expected_sorted_r_w_tuple_list)

    def get_topology_hopping(self, ts_fun, size_int, hop_int, allowed_lateness_int):
        order_source_tn = Tn.source(self.order_source_str)
        order_source_tn.to_zSet(Tn._from_records)
        order_tn = (
            order_source_tn
            .expire_hopping(ts_fun, size_int, hop_int, allowed_lateness_int)
            .map(lambda r: {"order_id": r["value"]["order_id"],
                            "customer_id": r["value"]["customer_id"],
                            "price": r["value"]["price"],
                            "ts": r["value"]["ts"]})
            .distinct()
        )
        sink_tn = order_tn.group_by_agg_hopping(
            ts_fun=lambda r: r["ts"],
            size_int=size_int,
            hop_int=hop_int,
            key_fun=lambda r: r["customer_id"],
            agg_fun=lambda agg_r, r: {"orders": agg_r["orders"] + 1,
                                      "total_price": agg_r["total_price"] + r["price"],
                                      "last_ts": max(agg_r["last_ts"], r["ts"])},
            agg_initial_any={"orders": 0, "total_price": 0, "last_ts": 0},
            project_fun=lambda key_any, agg_r: {"customer_id": key_any,
                                                "orders": agg_r["orders"],
                                                "total_price": agg_r["total_price"],
                                                "last_ts": agg_r["last_ts"]},
            trigger_positive_only_bool=False,
        ).sink(self.sink_str)
        tn = Tn.build(sink_tn)
        tn.from_zSet(Tn._to_records)
        return tn

    def get_topology_cumulative(self, ts_fun, size_int, step_int, allowed_lateness_int):
        order_source_tn = Tn.source(self.order_source_str)
        order_source_tn.to_zSet(Tn._from_records)
        order_tn = (
            order_source_tn
            .expire_cumulative(ts_fun, size_int, step_int, allowed_lateness_int)
            .map(lambda r: {"order_id": r["value"]["order_id"],
                            "customer_id": r["value"]["customer_id"],
                            "price": r["value"]["price"],
                            "ts": r["value"]["ts"]})
            .distinct()
        )
        sink_tn = order_tn.group_by_agg_cumulative(
            ts_fun=lambda r: r["ts"],
            size_int=size_int,
            step_int=step_int,
            key_fun=lambda r: r["customer_id"],
            agg_fun=lambda agg_r, r: {"orders": agg_r["orders"] + 1,
                                      "total_price": agg_r["total_price"] + r["price"],
                                      "last_ts": max(agg_r["last_ts"], r["ts"])},
            agg_initial_any={"orders": 0, "total_price": 0, "last_ts": 0},
            project_fun=lambda key_any, agg_r: {"customer_id": key_any,
                                                "orders": agg_r["orders"],
                                                "total_price": agg_r["total_price"],
                                                "last_ts": agg_r["last_ts"]},
            trigger_positive_only_bool=False,
        ).sink(self.sink_str)
        tn = Tn.build(sink_tn)
        tn.from_zSet(Tn._to_records)
        return tn

    def process_hopping(self, tn, r_list, ts_fun, size_int, hop_int, _allowed_lateness_int):
        # Keep the same helper interface as tumbling windows; lateness belongs
        # to the topology and must not affect batch boundaries.
        return self._process(
            tn,
            r_list,
            ts_fun,
            size_int,
            hop_int,
            Tn._assign_hopping(size_int, hop_int),
        )

    def process_cumulative(self, tn, r_list, ts_fun, size_int, step_int, _allowed_lateness_int):
        return self._process(
            tn,
            r_list,
            ts_fun,
            size_int,
            step_int,
            Tn._assign_cumulative(size_int, step_int),
        )

    def _process(self, tn, records, ts_fun, window_size, step, assign_fun):
        if not records:
            return []

        # Sorting is local to this call; records in later calls may still be late.
        records = sorted(records, key=ts_fun)
        first_ts = ts_fun(records[0])
        end_ts = ts_fun(records[-1])

        # Begin after the last aligned step seen so far. At startup, the first
        # observed timestamp is the only available lower bound for filling.
        if self.max_ts_int is None:
            start_ts = first_ts
        else:
            # A prior event may cover several future steps (hopping and
            # cumulative windows), so resume after its latest assigned end.
            previous_window_ends = assign_fun(self.max_ts_int)
            start_ts = (
                max(previous_window_ends)
                if previous_window_ends
                else (self.max_ts_int // step + 1) * step
            )

        # Window topologies need a neutral record to represent an empty window
        # and move its trigger forward. Expiry-only topologies do not use this
        # helper and can progress on later real records alone.
        filler_fun = lambda ts: self._order("", 0, 0, ts)
        filled_records = fill_empty_windows(
            records, start_ts, end_ts, ts_fun, assign_fun, step, filler_fun
        )

        # Step through event time in fixed intervals. allowed_lateness affects
        # when the topology expires state, not the size of these intervals.
        batches = split_by_time_gap(filled_records, ts_fun, 2 * window_size, self.max_ts_int)

        # Event-time progress is monotonic even when this call contains only
        # late records.
        self.max_ts_int = max(end_ts, self.max_ts_int) if self.max_ts_int is not None else end_ts
        output = []
        for batch in batches:
            source = {self.order_source_str: [(record, 1) for record in batch]}
            output.extend(tn.process(source)[self.sink_str])
        return output

    def test_hopping_warm_up_below_size_no_output(self):
        # Randfall: ts < size_int liefert in _assign_hopping [] -> kein Trigger/Filler-Leck.
        ts_fun = lambda r: r["value"]["ts"]
        tn = self.get_topology_hopping(ts_fun, 10, 5, 0)
        actual = self.process_hopping(tn, [self._order("1", 1, 10, 4)], ts_fun, 10, 5, 0)
        self.assert_output(actual, [])

    def test_hopping_overlap_single_event_no_redundant_fillers(self):
        # Randfall: Ein Event deckt mehrere überlappende Hops ab; nur echte Lücken werden gefüllt.
        ts_fun = lambda r: r["value"]["ts"]
        tn = self.get_topology_hopping(ts_fun, 10, 5, 0)
        actual = self.process_hopping(
            tn, [self._order("1", 1, 10, 12), self._order("2", 1, 20, 22)], ts_fun, 10, 5, 0
        )
        expected = [
            (self._agg(1, 1, 10, 12, 15), 1),
            (self._agg(1, 1, 10, 12, 20), 1),
        ]
        self.assert_output(actual, expected)

    def test_hopping_exact_hop_boundary_no_extra_filler(self):
        # Randfall: Folge-Batch startet exakt auf einer Hop-Grenze (15).
        ts_fun = lambda r: r["value"]["ts"]
        tn = self.get_topology_hopping(ts_fun, 10, 5, 0)
        self.process_hopping(tn, [self._order("1", 1, 10, 10)], ts_fun, 10, 5, 0)
        actual = self.process_hopping(tn, [self._order("2", 1, 5, 15)], ts_fun, 10, 5, 0)
        expected = [(self._agg(1, 1, 10, 10, 15), 1)]
        self.assert_output(actual, expected)

    def test_hopping_late_event_fanout_with_lateness(self):
        # Randfall: Late Event trifft mehrere Hops innerhalb allowed_lateness_int inkl. Retractions.
        ts_fun = lambda r: r["value"]["ts"]
        tn = self.get_topology_hopping(ts_fun, 10, 5, 15)
        self.process_hopping(tn, [self._order("1", 1, 10, 12), self._order("2", 1, 20, 27)], ts_fun, 10, 5, 15)
        actual = self.process_hopping(tn, [self._order("3", 1, 5, 13)], ts_fun, 10, 5, 15)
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
        actual = self.process_hopping(tn, [self._order("1", 1, 10, 10), self._order("2", 1, 10, 55)], ts_fun, 10, 5, 0)
        self.assertTrue(any(w == 1 and r["window_end"] == 15 for r, w in actual))

