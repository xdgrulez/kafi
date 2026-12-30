"""Source event-time expiry and window configuration.

An expiry object is attached to a source.  It describes both the source's
retention rule and, for window subclasses, how ``TopologyNode.process`` moves
event time forward between input batches.
"""


class Expiry:
    """Expire source records using ``expiry_fun(event_ts)``.

    ``split_interval_int`` controls the largest event-time span that one
    ``process`` step advances.  When omitted, the interval is inferred from
    the first record in each batch as ``expiry_fun(ts) - ts``.
    """

    def __init__(self, ts_fun, expiry_fun, split_interval_int=None):
        if not callable(ts_fun):
            raise TypeError("ts_fun must be callable")
        if not callable(expiry_fun):
            raise TypeError("expiry_fun must be callable")
        if split_interval_int is not None and split_interval_int <= 0:
            raise ValueError("split_interval_int must be greater than zero")
        self.ts_fun = ts_fun
        self.expiry_fun = expiry_fun
        self.split_interval_int = split_interval_int
        self.window_kind = None
        self.fill_step_int = None
        self.session_gap_int = None

    def attach(self, source_tn):
        """Add the corresponding explicit expiry operator to a source."""
        return source_tn.expire(self.ts_fun, self.expiry_fun)

    def split_interval(self, record):
        if self.split_interval_int is not None:
            return self.split_interval_int
        ts = self.ts_fun(record)
        interval = self.expiry_fun(ts) - ts
        return max(1, interval)


class Tumbling(Expiry):
    """Source retention and processing settings for tumbling windows."""

    def __init__(self, ts_fun, size_int, allowed_lateness_int=0):
        if size_int <= 0:
            raise ValueError("size_int must be greater than zero")
        self.size_int = size_int
        self.allowed_lateness_int = allowed_lateness_int
        super().__init__(ts_fun, lambda ts: ((ts // size_int) + 2) * size_int + allowed_lateness_int,
                         2 * size_int)
        self.window_kind = "aligned"
        self.fill_step_int = size_int

    def attach(self, source_tn):
        return source_tn.expire_tumbling(self.ts_fun, self.size_int, self.allowed_lateness_int)

    def get_assign_fun(self, source_tn):
        return source_tn._assign_tumbling(self.size_int)


class Hopping(Expiry):
    """Source retention and processing settings for hopping windows."""

    def __init__(self, ts_fun, size_int, hop_int, allowed_lateness_int=0):
        if size_int <= 0:
            raise ValueError("size_int must be greater than zero")
        if hop_int <= 0:
            raise ValueError("hop_int must be greater than zero")
        if hop_int > size_int:
            raise ValueError("hop_int must not exceed size_int")
        self.size_int = size_int
        self.hop_int = hop_int
        self.allowed_lateness_int = allowed_lateness_int
        super().__init__(ts_fun, lambda ts: _max_end(ts, self._assign(ts)) + size_int + allowed_lateness_int,
                         2 * size_int)
        self.window_kind = "aligned"
        self.fill_step_int = hop_int

    def _assign(self, ts):
        return _hopping_ends(ts, self.size_int, self.hop_int)

    def attach(self, source_tn):
        return source_tn.expire_hopping(self.ts_fun, self.size_int, self.hop_int,
                                        self.allowed_lateness_int)

    def get_assign_fun(self, source_tn):
        return source_tn._assign_hopping(self.size_int, self.hop_int)


class Cumulative(Expiry):
    """Source retention and processing settings for cumulative windows."""

    def __init__(self, ts_fun, size_int, step_int, allowed_lateness_int=0):
        if size_int <= 0:
            raise ValueError("size_int must be greater than zero")
        if step_int <= 0:
            raise ValueError("step_int must be greater than zero")
        if size_int % step_int:
            raise ValueError("step_int must divide size_int evenly")
        self.size_int = size_int
        self.step_int = step_int
        self.allowed_lateness_int = allowed_lateness_int
        super().__init__(ts_fun,
                         lambda ts: _max_end(ts, _cumulative_ends(ts, size_int, step_int))
                         + size_int + allowed_lateness_int,
                         2 * size_int)
        self.window_kind = "aligned"
        self.fill_step_int = step_int

    def attach(self, source_tn):
        return source_tn.expire_cumulative(self.ts_fun, self.size_int, self.step_int,
                                           self.allowed_lateness_int)

    def get_assign_fun(self, source_tn):
        return source_tn._assign_cumulative(self.size_int, self.step_int)


class Sliding(Expiry):
    """Source retention and processing settings for sliding windows."""

    def __init__(self, ts_fun, size_int, allowed_lateness_int=0):
        if size_int <= 0:
            raise ValueError("size_int must be greater than zero")
        self.size_int = size_int
        self.allowed_lateness_int = allowed_lateness_int
        super().__init__(ts_fun, lambda ts: ts + size_int + allowed_lateness_int,
                         2 * size_int)
        self.window_kind = "sliding"

    def attach(self, source_tn):
        return source_tn.expire_sliding(self.ts_fun, self.size_int, self.allowed_lateness_int)


class Session(Expiry):
    """Source retention and processing settings for session windows.

    ``max_session_int`` defaults to ``gap_int``.  It can be larger when the
    session operator retains state for longer than the close gap.
    """

    def __init__(self, ts_fun, gap_int, max_session_int=None, allowed_lateness_int=0):
        if gap_int <= 0:
            raise ValueError("gap_int must be greater than zero")
        self.gap_int = gap_int
        self.max_session_int = gap_int if max_session_int is None else max_session_int
        if self.max_session_int <= 0:
            raise ValueError("max_session_int must be greater than zero")
        self.allowed_lateness_int = allowed_lateness_int
        super().__init__(ts_fun,
                         lambda ts: ((ts // self.max_session_int) + 1) * self.max_session_int
                         + allowed_lateness_int,
                         2 * gap_int)
        self.window_kind = "session"
        self.session_gap_int = gap_int

    def attach(self, source_tn):
        return source_tn.expire_session(self.ts_fun, self.max_session_int,
                                        self.allowed_lateness_int)


def _max_end(ts, ends):
    return max(ends) if ends else ts


def _hopping_ends(ts, size, hop):
    first_end = (ts // hop) * hop + hop
    last_end = ((ts + size) // hop) * hop
    return [end for end in range(first_end, last_end + hop, hop) if end >= size]


def _cumulative_ends(ts, size, step):
    cycle_end = (ts // size) * size + size
    first_end = (ts // step) * step + step
    return [end for end in range(first_end, cycle_end + step, step) if end <= cycle_end]


# Descriptive aliases make the public class names easy to discover while
# keeping the concise names used in topology declarations.
TumblingExpiry = Tumbling
HoppingExpiry = Hopping
CumulativeExpiry = Cumulative
SlidingExpiry = Sliding
SessionExpiry = Session
