import itertools, json, random, uuid, unittest

from kafi.streams.topologynode import TopologyNode as Tn

#

class TestWindowsFillSplit(unittest.TestCase):
    def setUp(self):
        self.order_source_str = "orders"
        self.sink_str = "sink"
        #
        self.order_generator = OrderGenerator()

        ##

        self.min_ts_int = None
        self.max_ts_int = None

        ##
    #

    def test_tumbling_long_pause(self):
        size_int = 10
        allowed_lateness_int = 0
        #
        order_source_tn = Tn.source(self.order_source_str)
        order_source_tn.to_zSet(Tn._from_records)
        order_tn = (
            order_source_tn
            .map(lambda r: {"customer_id": r["value"]["customer_id"],
                            "price": r["value"]["price"],
                            "ts": r["value"]["ts"]})
            .expire_tumbling(lambda r: r["ts"], size_int, allowed_lateness_int)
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
        built_tn = Tn.build(sink_tn)
        built_tn.from_zSet(Tn._to_records)
        #
        print("=== Step 1: An order from customer 1 (price=1, ts=5) arrives ===")
        r_w_tuple_list = self.process(built_tn, customer_id_str=1, price_int=10, ts_int=5, w=1)
        self.assert_output(r_w_tuple_list, [])
        print("-> OK")

        print("=== Step 2: Another order from customer 1 (price=1, ts=47) arrives ===")
        r_w_tuple_list = self.process(built_tn, customer_id_str=2, price_int=1, ts_int=47, w=1)
        for r, w in r_w_tuple_list:
            if w == 1:
                print(json.dumps(r, indent=2))
        # self.assert_output(r_w_tuple_list, [])
        print("-> OK")

    #

    def process(self, built_tn, customer_id_str, price_int, ts_int, w=1):
        m = {"value": {"customer_id": customer_id_str, "price": price_int, "ts": ts_int}}
        ##

        self.min_ts_int = min(self.min_ts_int, ts_int) if self.min_ts_int is not None else ts_int
        self.max_ts_int = max(self.max_ts_int, ts_int) if self.max_ts_int is not None else ts_int

        #

        size_int = 10

        # 1. Fill
        
        fill_m_w_tuple_list = []
        fill_ts_int = None
        if self.max_ts_int - self.min_ts_int > size_int:
            div_int = self.max_ts_int // size_int
            for i in range(div_int):
                fill_ts_int = self.min_ts_int + (i + 1) * size_int
                fill_m = {"value": {"customer_id": "dummy", "price": 0, "ts": fill_ts_int}}
                fill_m_w_tuple_list.append((fill_m, 1))
        self.min_ts_int = fill_ts_int if fill_ts_int is not None else self.min_ts_int
        #
        m_w_tuple_list = fill_m_w_tuple_list + [(m, w)]
        #
        # print(m_w_tuple_list)
        
        # 2. Split
        
        batch_min_ts_int = min([m["value"]["ts"] for m, _ in m_w_tuple_list])
        batch_max_ts_int = max([m["value"]["ts"] for m, _ in m_w_tuple_list])
        if batch_max_ts_int - batch_min_ts_int > size_int:
            batches_int = (batch_max_ts_int - batch_min_ts_int) // size_int
            size = len(m_w_tuple_list) // batches_int
            it = iter(m_w_tuple_list)
            parts = [list(itertools.islice(it, size)) for _ in range(batches_int)]
            rest = list(it)
            parts.append(rest)
            m_w_tuple_list_list = parts
        else:
            m_w_tuple_list_list = [m_w_tuple_list]
        #
        # print(m_w_tuple_list_list)

        
        # 3. Process filled splits

        sink_str_r_w_tuple_list_dict = {}
        for m_w_tuple_list in m_w_tuple_list_list:
            sink_str_r_w_tuple_list_dict1 = built_tn.process({self.order_source_str: m_w_tuple_list})
            for sink_str, r_w_tuple_list in sink_str_r_w_tuple_list_dict1.items():
                sink_str_r_w_tuple_list_dict.setdefault(sink_str, [])
                sink_str_r_w_tuple_list_dict[sink_str] += r_w_tuple_list

        ##
        # sink_str_r_w_tuple_list_dict = built_tn.process({self.order_source_str: [(m, w)]})
        r_w_tuple_list = sink_str_r_w_tuple_list_dict[self.sink_str]
        r_w_tuple_list = [(r, w) for r, w in r_w_tuple_list if w != 0]
        #
        return r_w_tuple_list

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
