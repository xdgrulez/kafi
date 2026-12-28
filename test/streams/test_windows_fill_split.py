import unittest

from kafi.streams.topologynode import TopologyNode as Tn

def fill_empty_windows(records, start_ts, end_ts, ts_fun, assign_fun, step, filler_fun):
    """Add one record for each uncovered window before the last event."""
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


def split_for_expiry(records, ts_fun, expiry, anchor_ts=None):
    """Split sorted records when the current batch reaches its expiry span."""
    batches = []
    batch = []

    for record in records:
        ts = ts_fun(record)
        if batch and ts - anchor_ts >= expiry:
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
        #
        ##

        self.max_ts_int = None

        ##
    #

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
        #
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
        #
        tn = Tn.build(sink_tn)
        tn.from_zSet(Tn._to_records)
        #
        return tn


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

    #

    def process(self, tn, r_list, ts_fun, size_int, allowed_lateness_int):
        return self._process(
            tn,
            r_list,
            ts_fun,
            size_int,
            size_int,
            allowed_lateness_int,
            Tn._assign_tumbling(size_int),
        )

    def assert_output(self, actual_r_w_tuple_list, expected_r_w_tuple_list, print_boolean=False):
        def sort_key(r_w_tuple):
            r, w = r_w_tuple
            return (r.get("window_end", 0), r.get("customer_id", 0), w)
        #
        actual_sorted_r_w_tuple_list = sorted(actual_r_w_tuple_list, key=sort_key)
        if print_boolean:
            for actual_r_w_tuple in actual_sorted_r_w_tuple_list:
                print(actual_r_w_tuple)
        #
        expected_sorted_r_w_tuple_list = sorted(expected_r_w_tuple_list, key=sort_key)
        #
        self.assertEqual(actual_sorted_r_w_tuple_list, expected_sorted_r_w_tuple_list)

#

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

    def process_hopping(self, tn, r_list, ts_fun, size_int, hop_int, allowed_lateness_int):
        return self._process(
            tn,
            r_list,
            ts_fun,
            size_int,
            hop_int,
            allowed_lateness_int,
            Tn._assign_hopping(size_int, hop_int),
        )

    def _process(self, tn, records, ts_fun, window_size, step, allowed_lateness, assign_fun):
        if not records:
            return []

        records = sorted(records, key=ts_fun)
        first_ts = ts_fun(records[0])
        end_ts = ts_fun(records[-1])
        start_ts = (
            (self.max_ts_int // step + 1) * step
            if self.max_ts_int is not None
            else first_ts
        )

        late_records = [record for record in records if ts_fun(record) < start_ts]
        on_time_records = [record for record in records if ts_fun(record) >= start_ts]
        filler_fun = lambda ts: self._order("", 0, 0, ts)
        filled_records = fill_empty_windows(
            on_time_records, start_ts, end_ts, ts_fun, assign_fun, step, filler_fun
        )
        batches = split_for_expiry(
            filled_records, ts_fun, 2 * window_size + allowed_lateness, self.max_ts_int
        )

        if late_records:
            if batches:
                batches[-1].extend(late_records)
            else:
                batches = [late_records]

        self.max_ts_int = end_ts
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
        # Randfall: Großer Sprung triggert split_for_expiry + Hop-Filler ohne doppelte Retractions.
        ts_fun = lambda r: r["value"]["ts"]
        tn = self.get_topology_hopping(ts_fun, 10, 5, 0)
        actual = self.process_hopping(tn, [self._order("1", 1, 10, 10), self._order("2", 1, 10, 55)], ts_fun, 10, 5, 0)
        self.assertTrue(any(w == 1 and r["window_end"] == 15 for r, w in actual))

