import itertools, json, random, uuid, unittest

from kafi.streams.topologynode import TopologyNode as Tn

#

def fill_empty_windows(r_list, start_ts_int, end_ts_int, ts_fun, size_int):
    r_iterator = iter(r_list)
    r = next(r_iterator, None)
    ts_int = start_ts_int
    #
    while ts_int < end_ts_int:
        window_end_ts_int = (ts_int // size_int) * size_int + size_int
        found_r_in_window_bool = False
        #
        while r is not None and ts_fun(r) < window_end_ts_int:
            if ts_fun(r) >= ts_int:
                yield r
                found_r_in_window_bool = True
            r = next(r_iterator, None)
        #
        if not found_r_in_window_bool:
            yield {"value": {"customer_id": 0, "price": 0, "ts": window_end_ts_int - size_int}}
        #
        ts_int = window_end_ts_int

    while r is not None:
        yield r
        r = next(r_iterator, None)

def split_for_expiry(r_list, ts_fun, expiry_int, anchor_ts_int=None):
    batch_r_list = []
    batch_r_list_list = []

    for r in r_list:
        ts_int = ts_fun(r)
        if anchor_ts_int is None:
            anchor_ts_int = ts_int

        if batch_r_list and ts_int - anchor_ts_int > expiry_int:
            batch_r_list_list.append(batch_r_list)
            anchor_ts_int = ts_fun(batch_r_list[-1])
            batch_r_list = [r]
        else:
            batch_r_list.append(r)

    if batch_r_list:
        batch_r_list_list.append(batch_r_list)

    return batch_r_list_list

class TestWindowsFillSplit(unittest.TestCase):
    def setUp(self):
        self.order_source_str = "orders"
        self.sink_str = "sink"
        #
        self.order_generator = OrderGenerator()

        ##

        self.max_ts_int = None

        ##
    #

    def get_topology_tumbling(self, ts_fun, size_int, allowed_lateness_int):
        order_source_tn = Tn.source(self.order_source_str)
        order_source_tn.to_zSet(Tn._from_records)
        order_tn = (
            order_source_tn
            .expire_tumbling(ts_fun, size_int, allowed_lateness_int)
            .map(lambda r: {"customer_id": r["value"]["customer_id"],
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
        def ts_fun(r):
            return r["value"]["ts"]
        size_int = 10
        allowed_lateness_int = 0
        tn = self.get_topology_tumbling(ts_fun, size_int, allowed_lateness_int)
        #
        print("\n=== Step 1 ===")
        r_list = [{"value": {"customer_id": 1, "price": 10, "ts": 5}},
                  {"value": {"customer_id": 1, "price": 10, "ts": 47}}
                  ]
        r_w_tuple_list = self.process(tn, r_list, ts_fun, size_int, allowed_lateness_int)
        for r, w in r_w_tuple_list:
            print(json.dumps([r, w], indent=2))

        print("\n=== Step 2 ===")
        r_list = [{"value": {"customer_id": 1, "price": 10, "ts": 51}}]
        r_w_tuple_list = self.process(tn, r_list, ts_fun, size_int, allowed_lateness_int)
        for r, w in r_w_tuple_list:
            print(json.dumps([r, w], indent=2))
        # self.assert_output(r_w_tuple_list, [])
        # print("-> OK")

    #

    def process(self, tn, r_list, ts_fun, size_int, allowed_lateness_int):
        if not r_list:
            return []

        r_list.sort(key=ts_fun)

        start_ts_int = (
            (self.max_ts_int // size_int) * size_int + size_int
            if self.max_ts_int is not None
            else ts_fun(r_list[0])
        )
        end_ts_int = ts_fun(r_list[-1])

        late_r_list = [r for r in r_list if ts_fun(r) < start_ts_int]
        on_time_r_list = [r for r in r_list if ts_fun(r) >= start_ts_int]

        filled_r_list = list(
            fill_empty_windows(on_time_r_list, start_ts_int, end_ts_int, ts_fun, size_int)
        )

        split_batches = split_for_expiry(
            filled_r_list,
            ts_fun,
            size_int + size_int + allowed_lateness_int,
            self.max_ts_int,
        )

        if late_r_list:
            if split_batches:
                split_batches[-1].extend(late_r_list)
            else:
                split_batches = [late_r_list]

        self.max_ts_int = end_ts_int

        output_r_list = []
        for split_r_list in split_batches:
            sink = tn.process({self.order_source_str: [(r, 1) for r in split_r_list]})
            output_r_list += sink[self.sink_str]

        return output_r_list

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

class OrderGenerator:
    def __init__(self, customers_int=10, ts_int=0, ts_step_int=1):
        self.customers_int = customers_int
        self.customer_id_int = 0
        #
        self.ts_int = ts_int
        self.ts_step_int = ts_step_int

    def generate(self, n=1):
        m_list = []
        for _ in range(n):
            order_id_str = str(uuid.uuid4())
            m = {
                "key": order_id_str,
                "value": {"order_id": order_id_str,
                        "customer_id": random.randint(0, self.customers_int - 1),
                        "price": random.randint(1, 10000) / 100,
                        "ts": self.ts_int},
            }
            #
            self.ts_int += self.ts_step_int
            #
            m_list.append(m)
        #
        return m
