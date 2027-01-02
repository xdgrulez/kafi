import logging, sys
from types import SimpleNamespace

from pydbsp.progress import Feedback as ProgressFeedback

from pydbsp.circuit import Circuit
from pydbsp.compute import ComputeCtx
from pydbsp.core import Antichain, dbsp_time
from pydbsp.evaluate import Evaluator
from pydbsp.indexed_relational_operators import (
    DeltaLiftedDeltaLiftedGroupBy,
    IndexedDeltaLiftedDeltaLiftedJoin,
    LiftIndex,
    LiftLiftIndex,
)
from pydbsp.indexed_zset import IndexedZSetAddition
from pydbsp.operator import Differentiate, Input, Integrate, Lift1, Lift2, LiftIntegrate, LiftStreamIntroduction
from pydbsp.relational_operators import (
    DeltaLiftedDeltaLiftedDistinct,
    DeltaLiftedDeltaLiftedJoin,
    LiftProject
)
from pydbsp.storage import DictStorage
from pydbsp.zset import ZSet, ZSetAddition

import copy, uuid

import msgpack

import cloudpickle

#

logger = logging.getLogger(__name__)

#

default_pack_fun = msgpack.packb
default_unpack_fun = lambda x: msgpack.unpackb(x, strict_map_key=False)

#

class Expiry:
    """Expire source records using ``expiry_fun(ts_fun(r))``."""

    def __init__(self, ts_fun, expiry_fun):
        if not callable(ts_fun):
            raise TypeError("ts_fun must be callable")
        if not callable(expiry_fun):
            raise TypeError("expiry_fun must be callable")
        self.ts_fun = ts_fun
        self.expiry_fun = expiry_fun
        self.window_kind = None
        self.fill_step_int = None
        self.session_gap_int = None

    def add_expire_node(self, source_tn):
        """Add the corresponding explicit expiry operator to a source."""
        return source_tn.expire(self.ts_fun, self.expiry_fun)

    def _split_interval(self, r):
        if self.window_kind == "session":
            return 2 * self.session_gap_int
        if self.window_kind is not None:
            return 2 * self.size_int
        ts = self.ts_fun(r)
        interval = self.expiry_fun(ts) - ts
        return max(1, interval)


class Tumbling(Expiry):
    """Source retention and processing settings for tumbling windows."""

    def __init__(self, ts_fun, size_int, lateness_int=0):
        if size_int <= 0:
            raise ValueError("size_int must be greater than zero")
        self.size_int = size_int
        self.lateness_int = lateness_int
        super().__init__(
            ts_fun,
            lambda ts: ((ts // size_int) + 2) * size_int + lateness_int,
        )
        self.window_kind = "aligned"
        self.fill_step_int = size_int

    def add_expire_node(self, source_tn):
        return source_tn.expire_tumbling(self.ts_fun, self.size_int, self.lateness_int)

    def get_assign_fun(self, source_tn):
        return source_tn._assign_tumbling(self.size_int)


class Hopping(Expiry):
    """Source retention and processing settings for hopping windows."""

    def __init__(self, ts_fun, size_int, hop_int, lateness_int=0):
        if size_int <= 0:
            raise ValueError("size_int must be greater than zero")
        if hop_int <= 0:
            raise ValueError("hop_int must be greater than zero")
        if hop_int > size_int:
            raise ValueError("hop_int must not exceed size_int")
        self.size_int = size_int
        self.hop_int = hop_int
        self.lateness_int = lateness_int
        super().__init__(
            ts_fun,
            lambda ts: _max_end(ts, self._assign(ts)) + size_int + lateness_int,
        )
        self.window_kind = "aligned"
        self.fill_step_int = hop_int

    def _assign(self, ts):
        return _hopping_ends(ts, self.size_int, self.hop_int)

    def add_expire_node(self, source_tn):
        return source_tn.expire_hopping(self.ts_fun, self.size_int, self.hop_int,
                                        self.lateness_int)

    def get_assign_fun(self, source_tn):
        return source_tn._assign_hopping(self.size_int, self.hop_int)


class Cumulative(Expiry):
    """Source retention and processing settings for cumulative windows."""

    def __init__(self, ts_fun, size_int, step_int, lateness_int=0):
        if size_int <= 0:
            raise ValueError("size_int must be greater than zero")
        if step_int <= 0:
            raise ValueError("step_int must be greater than zero")
        if size_int % step_int:
            raise ValueError("step_int must divide size_int evenly")
        self.size_int = size_int
        self.step_int = step_int
        self.lateness_int = lateness_int
        super().__init__(
            ts_fun,
            lambda ts: (
                _max_end(ts, _cumulative_ends(ts, size_int, step_int))
                + size_int + lateness_int
            ),
        )
        self.window_kind = "aligned"
        self.fill_step_int = step_int

    def add_expire_node(self, source_tn):
        return source_tn.expire_cumulative(self.ts_fun, self.size_int, self.step_int,
                                           self.lateness_int)

    def get_assign_fun(self, source_tn):
        return source_tn._assign_cumulative(self.size_int, self.step_int)


class Sliding(Expiry):
    """Source retention and processing settings for sliding windows."""

    def __init__(self, ts_fun, size_int, lateness_int=0):
        if size_int <= 0:
            raise ValueError("size_int must be greater than zero")
        self.size_int = size_int
        self.lateness_int = lateness_int
        super().__init__(
            ts_fun,
            lambda ts: ts + size_int + lateness_int,
        )
        self.window_kind = "sliding"

    def add_expire_node(self, source_tn):
        return source_tn.expire_sliding(self.ts_fun, self.size_int, self.lateness_int)


class Session(Expiry):
    """Source retention and processing settings for session windows.

    ``max_session_int`` defaults to ``gap_int``.  It can be larger when the
    session operator retains state for longer than the close gap.
    """

    def __init__(self, ts_fun, gap_int, max_session_int=None, lateness_int=0):
        if gap_int <= 0:
            raise ValueError("gap_int must be greater than zero")
        self.gap_int = gap_int
        self.max_session_int = gap_int if max_session_int is None else max_session_int
        if self.max_session_int <= 0:
            raise ValueError("max_session_int must be greater than zero")
        self.lateness_int = lateness_int
        super().__init__(
            ts_fun,
            lambda ts: (
                ((ts // self.max_session_int) + 1) * self.max_session_int
                + lateness_int
            ),
        )
        self.window_kind = "session"
        self.session_gap_int = gap_int

    def add_expire_node(self, source_tn):
        return source_tn.expire_session(self.ts_fun, self.max_session_int,
                                        self.lateness_int)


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


def _split_by_time_gap(records, ts_fun, max_time_gap, anchor_ts=None):
    """Split sorted weighted records after fixed event-time intervals."""
    batches = []
    batch = []
    for record, weight in records:
        ts = ts_fun(record)
        if batch and anchor_ts is not None and ts - anchor_ts >= max_time_gap:
            batches.append(batch)
            anchor_ts = ts_fun(batch[-1][0])
            batch = []
        if anchor_ts is None:
            anchor_ts = ts
        batch.append((record, weight))
    if batch:
        batches.append(batch)
    return batches


def _fill_aligned_windows(records, start_ts, end_ts, ts_fun, assign_fun,
                          step_int, filler_fun, coverage_records=None):
    """Fill uncovered fixed-grid window ends in timestamp order."""
    coverage_records = records if coverage_records is None else coverage_records
    covered_ends = {
        window_end
        for record, _ in coverage_records
        for window_end in assign_fun(ts_fun(record))
    }
    first_end = (start_ts // step_int + 1) * step_int
    fillers = []
    for window_end in range(first_end, end_ts, step_int):
        if window_end not in covered_ends:
            filler = filler_fun(window_end - step_int)
            fillers.append((filler, 1))
            covered_ends.update(assign_fun(ts_fun(filler)))

    merged = []
    filler_index = 0
    for record_pair in records:
        while (filler_index < len(fillers)
               and ts_fun(fillers[filler_index][0]) < ts_fun(record_pair[0])):
            merged.append(fillers[filler_index])
            filler_index += 1
        merged.append(record_pair)
    merged.extend(fillers[filler_index:])
    return merged


def _fill_sliding_windows(records, ts_fun, size_int, pending_ends,
                          watermark, filler_fun):
    """Close observed sliding windows as real input reaches their ends."""
    output = []
    watermark = float("-inf") if watermark is None else watermark
    pending = set(pending_ends)
    index = 0
    while index < len(records):
        ts = ts_fun(records[index][0])
        end = index + 1
        while end < len(records) and ts_fun(records[end][0]) == ts:
            end += 1

        same_time = records[index:end]
        if not any(weight > 0 for _, weight in same_time):
            output.extend(same_time)
            index = end
            continue

        due = sorted(window_end for window_end in pending if window_end < ts)
        output.extend((filler_fun(window_end), 1) for window_end in due)
        pending.difference_update(due)

        output.extend(same_time)
        for record, weight in same_time:
            if weight <= 0:
                continue
            window_end = ts_fun(record) + size_int
            if window_end > watermark:
                pending.add(window_end)

        due = sorted(window_end for window_end in pending if window_end == ts)
        output.extend((filler_fun(window_end), 1) for window_end in due)
        pending.difference_update(due)
        index = end

    pending_ends.clear()
    pending_ends.update(pending)
    return output


def _fill_session_windows(records, ts_fun, gap_int, pending_ends,
                          watermark, filler_fun):
    """Use neutral source records to advance past observed session gaps."""
    output = []
    watermark = float("-inf") if watermark is None else watermark
    pending = set(pending_ends)
    index = 0
    while index < len(records):
        ts = ts_fun(records[index][0])
        end = index + 1
        while end < len(records) and ts_fun(records[end][0]) == ts:
            end += 1

        same_time = records[index:end]
        if not any(weight > 0 for _, weight in same_time):
            output.extend(same_time)
            index = end
            continue

        due = sorted(session_end for session_end in pending if session_end < ts)
        output.extend((filler_fun(session_end), 1) for session_end in due)
        pending.difference_update(due)

        output.extend(same_time)
        session_end = ts + gap_int
        if session_end > watermark:
            pending.add(session_end)

        due = sorted(session_end for session_end in pending if session_end == ts)
        output.extend((filler_fun(session_end), 1) for session_end in due)
        pending.difference_update(due)
        index = end

    pending_ends.clear()
    pending_ends.update(pending)
    return output

#

class TopologyNode:
    def __init__(self, name_str, mother_tn_set, build_fun, **kwargs):
        """Create a topology node based on its set of mother nodes upstream.
        
        Args:
            name_str: name for this node
            mother_tn_set: set of mother nodes upstream
            build_fun: function to wire this node's logic into the pydbsp circuit
            **kwargs: passed through to the underlying node(s)"""
        self._name_str = name_str
        self._id_str = str(uuid.uuid4())
        self._mother_tn_set = mother_tn_set
        self._build_fun = build_fun
        #
        self._evaluator = None
        self._output_nodeId = None
        #
        self._pack_fun = self.get_fun(lambda tn: tn._pack_fun, default_pack_fun, "pack_fun", **kwargs)
        self._unpack_fun = self.get_fun(lambda tn: tn._unpack_fun, default_unpack_fun, "unpack_fun", **kwargs)
        #
        self._to_zSet_fun = self.get_fun(lambda tn: tn._to_zSet_fun, self.from_records, "to_zSet_fun", **kwargs)
        self._from_zSet_fun = self.get_fun(lambda tn: tn._from_zSet_fun, self.to_records, "to_zSet_fun", **kwargs)
        #
        self._source_str = None
        self._sink_str = None
        self._sink_str_list = None
        # Source-level event-time processing configuration and progress.
        self._source_expiry = None
        self._filler_fun = None
        self._source_input_tn = None
        self.max_seen_ts_int = None
        self._pending_window_ends = set()
        #
        self._reset_fun = None

    #

    # The pack, unpack, to_zSet, from_zSet function is either:
    # * provided in kwargs,
    # * inherited from the mothers (must not conflict for binary operators), or
    # * the default function.
    def get_fun(self, get_fun_from_tn, default_fun, fun_str, **kwargs):
        if fun_str in kwargs:
            return kwargs[fun_str]
        else:
            other_fun = None
            for mother_tn in self._mother_tn_set:
                fun = get_fun_from_tn(mother_tn)
                if other_fun and not fun == other_fun:
                    logger.warning(f"Binary operator {self._name_str} ({self._id_str}) has conflicting {fun_str} functions.")
                other_fun = fun
            #
            return other_fun if other_fun else default_fun

    ###
    # Stateless operators
    ###

    # Map

    def _map(self, _map_fun, **kwargs):
        """Transform each record/weight pair into another record/weight pair..
        
        Args:
            _map_fun: (r, w) -> (r, w) - map function
            **kwargs: passed through to the underlying node(s)
        Returns:
            tn: the newly created topology node of the operator"""
        def __map_fun(zSet):
            out_inner_dict = {}
            for packed_r, w in zSet.inner.items():
                out_r, out_w = _map_fun(tn._unpack_fun(packed_r), w)
                #
                if out_w != 0:
                    out_packed_r = tn._pack_fun(out_r)
                    out_inner_dict[out_packed_r] = out_inner_dict.get(out_packed_r, 0) + out_w
            #
            return ZSet(out_inner_dict)
        #
        def _build_fun(evaluator):
            tn._evaluator = evaluator
            #
            input_nodeId = self._output_nodeId
            #
            lift1_nodeId = Lift1(f=__map_fun).connect(evaluator.circuit, (input_nodeId,))
            #
            tn._output_nodeId = lift1_nodeId
        #
        current_class = type(self)
        tn = current_class("_map_op", {self}, _build_fun, **kwargs)
        #
        return tn

    def map(self, map_fun, **kwargs):
        """Transform each record into another record.
        
        Args:
            map_fun: r -> r - map function
            **kwargs: passed through to the underlying node(s)
        Returns:
            tn: the newly created topology node of the operator"""
        def _map_fun(r, w):
            out_r = map_fun(r)
            #
            return out_r, w
        #
        tn = self._map(_map_fun, **kwargs)
        tn._name_str = "map_op"
        #
        return tn

    def peek(self, prefix_str=None, peek_fun=None, **kwargs):
        """Cause a side effect on a record. The records pass through unchanged.
        
        Args:
            prefix_str: label printed before each record (if peek_fun is None; default: no prefix)
            peek_fun: r -> None - cause a side effect on record r (default if peek_fun is None: print)
            **kwargs: passed through to the underlying node(s)
        Returns:
            tn: the newly created topology node of the operator"""
        def map_fun(r):
            peek_fun(r)
            #
            return r
        #
        if peek_fun is None:
            peek_fun = lambda r: print(r) if prefix_str is None else print(f"{prefix_str}: {r}")
        #
        tn = self.map(map_fun, **kwargs)
        tn._name_str = "peek_op"
        #
        return tn

    def _peek(self, prefix_str=None, _peek_fun=None, **kwargs):
        """Cause a side effect on a record/weight pair. The records pass through unchanged.
        
        Args:
            prefix_str: label printed before each record/weight pair (if _peek_fun is None; default: no prefix)
            peek_fun: (r, w) -> None - cause a side effect on record/weight pair (r, w) (default if _peek_fun is None: print)
            **kwargs: passed through to the underlying node(s)
        Returns:
            tn: the newly created topology node of the operator"""
        def _map_fun(r, w):
            _peek_fun(r, w)
            #
            return r, w
        #
        if _peek_fun is None:
            _peek_fun = lambda r, w: print((r, w)) if prefix_str is None else print(f"{prefix_str}: {(r, w)}")
        #
        tn = self._map(_map_fun, **kwargs)
        tn._name_str = "_peek_op"
        #
        return tn

    def _neg(self, **kwargs):
        """Negate/flip the weight of a record.
        
        Args:
            **kwargs: passed through to the underlying node(s)
        Returns:
            tn: the newly created topology node of the operator"""
        def _map_fun(r, w):
            return r, -w
        #
        tn = self._map(_map_fun, **kwargs)
        tn._name_str = "_neg_op"
        #
        return tn

    # Flatmap

    def _flatmap(self, _flatmap_fun, **kwargs):
        """Explode each (r, w) pair into an iterable of (r, w) pairs.
        
        Args:
            _flatmap_fun: (r, w) -> iterable((r, w))
            **kwargs: passed through to the underlying node(s)
        Returns:
            tn: the newly created topology node of the operator"""
        def __flatmap_fun(zSet):
            out_inner_dict = {}
            for packed_r, w in zSet.inner.items():
                for out_r, out_w in _flatmap_fun(tn._unpack_fun(packed_r), w):
                    out_packed_key_any = tn._pack_fun(out_r)
                    out_inner_dict[out_packed_key_any] = out_inner_dict.get(out_packed_key_any, 0) + out_w
            return ZSet({out_packed_key_any: out_w for out_packed_key_any, out_w in out_inner_dict.items() if out_w != 0})
        #
        def _build_fun(evaluator):
            tn._evaluator = evaluator
            #
            input_nodeId = self._output_nodeId
            #
            lift1_nodeId = Lift1(f=__flatmap_fun).connect(evaluator.circuit, (input_nodeId,))
            #
            tn._output_nodeId = lift1_nodeId
        #
        current_class = type(self)
        tn = current_class("_flatmap_op", {self}, _build_fun, **kwargs)
        #
        return tn

    def flatmap(self, flatmap_fun, **kwargs):
        """Explode each record into an iterable of records interpreted as an unordered set.
        
        Args:
            flatmap_fun: r -> iterable of r
            **kwargs: passed through to the underlying node(s)
        Returns:
            tn: the newly created topology node of the operator"""
        def _flatmap_fun(r, w):
            out_r_set = flatmap_fun(r)
            #
            return [(out_r, w) for out_r in out_r_set]
        #
        tn = self._flatmap(_flatmap_fun, **kwargs)
        tn._name_str = "flatmap_op"
        #
        return tn

    # Filter

    def _filter(self, _filter_fun, **kwargs):
        """Filter record/weight pairs according to a predicate.
        
        Args:
            _filter_fun: internal (r, w) -> bool - filter predicate
            **kwargs: passed through to the underlying node(s)
        Returns:
            tn: the newly created topology node of the operator"""
        def __filter_fun(zSet):
            out_inner_dict = {}
            for packed_r, w in zSet.inner.items():
                if _filter_fun(tn._unpack_fun(packed_r), w):
                    out_inner_dict[packed_r] = w
            #
            return ZSet(out_inner_dict)
        #
        def _build_fun(evaluator):
            tn._evaluator = evaluator
            #
            input_nodeId = self._output_nodeId
            #
            lift1_nodeId = Lift1(f=__filter_fun).connect(evaluator.circuit, (input_nodeId,))
            #
            tn._output_nodeId = lift1_nodeId
        #
        current_class = type(self)
        tn = current_class("_filter_op", {self}, _build_fun, **kwargs)
        #
        return tn

    def filter(self, filter_fun, **kwargs):
        """Filter records according to a predicate.
        
        Args:
            filter_fun: r -> bool - filter predicate
            **kwargs: passed through to the underlying node(s)
        Returns:
            tn: the newly created topology node of the operator"""
        def _filter_fun(r, _):
            return filter_fun(r)
        #
        tn = self._filter(_filter_fun, **kwargs)
        tn._name_str = "filter_op"
        #
        return tn

    def merge(self, other_tn, **kwargs):
        """Merge two topology nodes.
        
        Args:
            other_tn: the other topology node
            **kwargs: passed through to the underlying node(s)
        Returns:
            tn: the newly created topology node of the operator"""
        def _build_fun(evaluator):
            tn._evaluator = evaluator
            #
            g = ZSetAddition()
            #
            l_input_nodeId = self._output_nodeId
            r_input_nodeId = other_tn._output_nodeId
            #
            l_liftStreamIntroduction_nodeId = tn.liftStreamIntroduction(g, evaluator, l_input_nodeId)
            r_liftStreamIntroduction_nodeId = tn.liftStreamIntroduction(g, evaluator, r_input_nodeId)
            lift2_add_nodeId = Lift2(op=g.add).connect(evaluator.circuit, (l_liftStreamIntroduction_nodeId, r_liftStreamIntroduction_nodeId))
            #
            tn._output_nodeId = lift2_add_nodeId
        #
        current_class = type(self)
        tn = current_class("merge_op", {self, other_tn}, _build_fun, **kwargs)
        #
        return tn

    ###
    # Stateful operators
    ###

    # Join

    def join(self, right_tn, left_key_fun, right_key_fun, project_fun, **kwargs):
        """Equi-join two topology nodes based on keys from both sides.
        
        Args:
            right_tn: the other topology node to join with
            left_key_fun: l_r -> key - get the key of the left record l_r
            right_key_fun: r_r -> key - get the key of the right record r_r
            project_fun: (l_r, r_r) -> r - projection function for left record l_r and right record r_r
            **kwargs: passed through to the underlying node(s)
        Returns:
            tn: the newly created topology node of the operator"""
        def _left_key_fun(left_packed_r):
            left_r = tn._unpack_fun(left_packed_r)
            return tn._pack_fun(left_key_fun(left_r))
        #
        def _right_key_fun(right_packed_r):
            right_r = tn._unpack_fun(right_packed_r)
            return tn._pack_fun(right_key_fun(right_r))
        #
        def _project_fun(_, left_packed_r, right_packed_r):
            left_r = tn._unpack_fun(left_packed_r)
            right_r = tn._unpack_fun(right_packed_r)
            return tn._pack_fun(project_fun(left_r, right_r))
        #
        def _build_fun(evaluator):
            tn._evaluator = evaluator
            #
            g = ZSetAddition()
            l_g_idx = IndexedZSetAddition(g, _left_key_fun)
            r_g_idx = IndexedZSetAddition(g, _right_key_fun)
            #
            l_input_nodeId = self._output_nodeId
            r_input_nodeId = right_tn._output_nodeId
            #
            l_liftStreamIntroduction_nodeId = tn.liftStreamIntroduction(g, evaluator, l_input_nodeId)
            r_liftStreamIntroduction_nodeId = tn.liftStreamIntroduction(g, evaluator, r_input_nodeId)
            l_liftIndex_nodeId = LiftIndex(indexer=_left_key_fun).connect(evaluator.circuit, (l_liftStreamIntroduction_nodeId,))
            r_liftIndex_nodeId = LiftIndex(indexer=_right_key_fun).connect(evaluator.circuit, (r_liftStreamIntroduction_nodeId,))
            indexedDeltaLiftedDeltaLiftedJoin_nodeId = IndexedDeltaLiftedDeltaLiftedJoin(
                proj=_project_fun,
                group_a=l_g_idx,
                group_b=r_g_idx,
                out_group=g,
            ).connect(evaluator.circuit, (l_liftIndex_nodeId, r_liftIndex_nodeId))
            #
            tn._output_nodeId = indexedDeltaLiftedDeltaLiftedJoin_nodeId
        #
        current_class = type(self)
        tn = current_class("join_op", {self, right_tn}, _build_fun, **kwargs)
        #
        return tn

    def join_lookup(self, right_tn, left_key_fun, right_key_fun, project_fun, **kwargs):
        """Join each new left record with the current state of the right side. Similar
        to a Stream/Table join in classical stream processing.

        Unlike join() and join_pred(), join_lookup() only retains the right side.
        Right-side changes update the lookup state without producing output for left
        records seen in earlier processing steps. The left side must be
        append-only; negative left weights are rejected. A left-side miss is
        discarded and is not replayed when the right side changes later.

        The right input is interpreted as changes to a weighted Z-set relation,
        not as a repeated full snapshot. All matching right records participate
        and output weights are multiplied. For table semantics, the caller must
        maintain at most one live right record with weight +1 per key. compact()
        establishes this invariant for Kafka changelog topics while also
        handling updates and tombstones.

        Right-side changes from the current processing step are applied before
        the left-side lookup.

        Current state follows processing steps, not event timestamps. Preserve
        order-sensitive same-key changelog updates in separate steps, or choose
        the final update per key before compacting a right-only batch. Input
        normalization does not preserve arbitrary ordered transitions in a Z-set.

        Args:
            right_tn: the topology node providing the lookup state
            left_key_fun: l_r -> key - get the key of the left record l_r
            right_key_fun: r_r -> key - get the key of the right record r_r
            project_fun: (l_r, r_r) -> r - projection function for a match
            **kwargs: passed through to the underlying node(s)
        Returns:
            tn: the newly created topology node of the operator
        Raises:
            ValueError: if the current left input contains a negative weight;
                reset or restore the topology before processing another step
        """
        def _left_key_fun(left_packed_r):
            left_r = tn._unpack_fun(left_packed_r)
            return tn._pack_fun(left_key_fun(left_r))
        #
        def _right_key_fun(right_packed_r):
            right_r = tn._unpack_fun(right_packed_r)
            return tn._pack_fun(right_key_fun(right_r))
        #
        def _project_fun(left_packed_r, right_packed_r):
            left_r = tn._unpack_fun(left_packed_r)
            right_r = tn._unpack_fun(right_packed_r)
            return tn._pack_fun(project_fun(left_r, right_r))
        #
        def _lookup_fun(left_indexed_zSet, right_indexed_zSet):
            for _, left_w in left_indexed_zSet.inner.items():
                if left_w < 0:
                    raise ValueError("join_lookup() requires an append-only left input (weight >= 0)")
            #
            out_inner_dict = {}
            for packed_key_any, left_packed_r_set in left_indexed_zSet.index_to_value.items():
                right_packed_r_set = right_indexed_zSet.index_to_value.get(packed_key_any)
                if not right_packed_r_set:
                    continue
                #
                for left_packed_r in left_packed_r_set:
                    left_w = left_indexed_zSet.inner[left_packed_r]
                    for right_packed_r in right_packed_r_set:
                        right_w = right_indexed_zSet.inner[right_packed_r]
                        out_packed_r = _project_fun(left_packed_r, right_packed_r)
                        out_inner_dict[out_packed_r] = out_inner_dict.get(out_packed_r, 0) + left_w * right_w
            #
            return ZSet({out_packed_r: out_w for out_packed_r, out_w in out_inner_dict.items() if out_w != 0})
        #
        def _build_fun(evaluator):
            tn._evaluator = evaluator
            #
            g = ZSetAddition()
            r_g_idx = IndexedZSetAddition(g, _right_key_fun)
            #
            l_input_nodeId = self._output_nodeId
            r_input_nodeId = right_tn._output_nodeId
            #
            l_liftStreamIntroduction_nodeId = tn.liftStreamIntroduction(g, evaluator, l_input_nodeId)
            r_liftStreamIntroduction_nodeId = tn.liftStreamIntroduction(g, evaluator, r_input_nodeId)
            l_liftIndex_nodeId = LiftIndex(indexer=_left_key_fun).connect(evaluator.circuit, (l_liftStreamIntroduction_nodeId,))
            r_liftIndex_nodeId = LiftIndex(indexer=_right_key_fun).connect(evaluator.circuit, (r_liftStreamIntroduction_nodeId,))
            #
            r_liftIntegrate_nodeId = LiftIntegrate(group=r_g_idx).connect(evaluator.circuit, (r_liftIndex_nodeId,))
            r_integrateLiftIntegrate_nodeId = Integrate(group=r_g_idx).connect(evaluator.circuit, (r_liftIntegrate_nodeId,))
            joinLookup_nodeId = Lift2(op=_lookup_fun).connect(evaluator.circuit, (l_liftIndex_nodeId, r_integrateLiftIntegrate_nodeId))
            #
            tn._output_nodeId = joinLookup_nodeId
        #
        current_class = type(self)
        tn = current_class("join_lookup_op", {self, right_tn}, _build_fun, **kwargs)
        #
        return tn
    
    def join_pred(self, right_tn, predicate_fun, project_fun, **kwargs):
        """Join two topology nodes based on an arbitrary predicate.
        
        Args:
            right_tn: the other topology node to join with
            predicate_fun: (l_r, r_r) -> bool - the join predicate for left record l_r and right record r_r
            project_fun: (l_r, r_r) -> r - projection function for left record l_r and right record r_r
            **kwargs: passed through to the underlying node(s)
        Returns:
            tn: the newly created topology node of the operator"""
        def _predicate_fun(left_packed_r, right_packed_r):
            left_r = tn._unpack_fun(left_packed_r)
            right_r = tn._unpack_fun(right_packed_r)
            return predicate_fun(left_r, right_r)
        #
        def _project_fun(left_packed_r, right_packed_r):
            left_r = tn._unpack_fun(left_packed_r)
            right_r = tn._unpack_fun(right_packed_r)
            return tn._pack_fun(project_fun(left_r, right_r))
        #
        def _build_fun(evaluator):
            tn._evaluator = evaluator
            #
            g = ZSetAddition()
            #
            l_input_nodeId = self._output_nodeId
            r_input_nodeId = right_tn._output_nodeId
            #
            l_liftStreamIntroduction_nodeId = tn.liftStreamIntroduction(g, evaluator, l_input_nodeId)
            r_liftStreamIntroduction_nodeId = tn.liftStreamIntroduction(g, evaluator, r_input_nodeId)
            deltaLiftedDeltaLiftedJoin_nodeId = DeltaLiftedDeltaLiftedJoin(
                pred=_predicate_fun,
                proj=_project_fun,
                group_a=g,
                group_b=g,
                out_group=g,
            ).connect(evaluator.circuit, (l_liftStreamIntroduction_nodeId, r_liftStreamIntroduction_nodeId))
            #
            tn._output_nodeId = deltaLiftedDeltaLiftedJoin_nodeId
        #
        current_class = type(self)
        tn = current_class("join_pred_op", {self, right_tn}, _build_fun, **kwargs)
        #
        return tn

    # Group By + Aggregation

    def group_by_agg(self, key_fun, value_fun, agg_fun, agg_initial_any, project_fun, **kwargs):
        """Group values by key and aggregate the values.
        
        Args:
            key_fun: r -> key_any - function to get the key
            value_fun: r -> value_any - function to get the value to aggregate
            agg_fun: (agg any, value_any) -> aggregate function; agg_any: running aggregate, value_any: current value
            agg_initial_any: initial aggregate
            project_fun: (key_any, agg_any) -> r - projection function
            **kwargs: passed through to the underlying node(s)
        Returns:
            tn: the newly created topology node of the operator"""
        def _key_fun(packed_r):
            r = tn._unpack_fun(packed_r)
            return tn._pack_fun(key_fun(r))
        #
        def _value_fun(packed_r):
            r = tn._unpack_fun(packed_r)
            return tn._pack_fun(value_fun(r))
        #
        def _agg_fun(packed_r_w_tuple_list):
            packed_agg_any = _agg_initial
            #
            for packed_r, _ in packed_r_w_tuple_list:
                packed_select_any = _value_fun(packed_r)
                #
                agg_any = tn._unpack_fun(packed_agg_any)
                select_any = tn._unpack_fun(packed_select_any)
                #
                packed_agg_any = tn._pack_fun(agg_fun(agg_any, select_any))
            #
            return packed_agg_any
        #
        def _project_fun(packed_key_any_packed_sum_any_tuple):
            packed_key_any, packed_sum_any = packed_key_any_packed_sum_any_tuple
            r = project_fun(tn._unpack_fun(packed_key_any), tn._unpack_fun(packed_sum_any))
            return tn._pack_fun(r)
        #
        def _build_fun(evaluator):
            tn._evaluator = evaluator
            #
            g = ZSetAddition()
            g_idx = IndexedZSetAddition[str, str](g, _key_fun)
            #
            input_nodeId = self._output_nodeId
            #
            liftStreamIntroduction_nodeId = tn.liftStreamIntroduction(g, evaluator, input_nodeId)
            liftLiftIndex_nodeId = LiftLiftIndex(indexer=_key_fun).connect(evaluator.circuit, (liftStreamIntroduction_nodeId,))
            deltaLiftedDeltaLiftedGroupBy_nodeId = DeltaLiftedDeltaLiftedGroupBy(
                aggregate=_agg_fun,
                group=g_idx,
                out_group=g,
            ).connect(evaluator.circuit, (liftLiftIndex_nodeId,))
            liftProject_nodeId = LiftProject(f=_project_fun).connect(evaluator.circuit, (deltaLiftedDeltaLiftedGroupBy_nodeId,))
            integrate_nodeId = Integrate(group=g).connect(evaluator.circuit, (liftProject_nodeId,))
            differentiate_nodeId = Differentiate(group=g).connect(evaluator.circuit, (integrate_nodeId,))
            #
            tn._output_nodeId = differentiate_nodeId
        #
        current_class = type(self)
        tn = current_class("group_by_agg_op", {self}, _build_fun, **kwargs)
        #
        _agg_initial = tn._pack_fun(agg_initial_any)
        #
        return tn

    def group_by_sum(self, key_fun, value_fun, project_fun, sum_initial_any=0, **kwargs):
        """Sum values per key.
        
        Args:
            key_fun: r -> key_any - function to get the key
            value_fun: r -> value_any - function to get the value to aggregate
            project_fun: (key_any, agg_any) -> r - projection function
            sum_initial_any: initial sum (default: 0)
            **kwargs: passed through to the underlying node(s)
        Returns:
            tn: the newly created topology node of the operator"""
        tn = self.group_by_agg(key_fun, value_fun, lambda agg_any, value_any: agg_any + value_any, sum_initial_any, project_fun, **kwargs)
        tn._name_str = "group_by_sum_op"
        #
        return tn

    def group_by_max(self, key_fun, value_fun, project_fun, max_initial_any=0, **kwargs):
        """Maximum of values per key.
        
        Args:
            key_fun: r -> key_any - function to get the key
            value_fun: r -> value_any - function to get the value to aggregate
            project_fun: (key_any, agg_any) -> r - projection function
            max_initial_any: initial maximum (default: 0)
            **kwargs: passed through to the underlying node(s)
        Returns:
            tn: the newly created topology node of the operator"""
        tn = self.group_by_agg(key_fun, value_fun, lambda agg_any, value_any: max(agg_any, value_any), max_initial_any, project_fun, **kwargs)
        tn._name_str = "group_by_max_op"
        #
        return tn

    def group_by_min(self, key_fun, value_fun, project_fun, min_initial_any=sys.maxsize, **kwargs):
        """Minimum of values per key.
        
        Args:
            key_fun: r -> key_any - function to get the key
            value_fun: r -> value_any - function to get the value to aggregate
            project_fun: (key_any, agg_any) -> r - projection function
            min_initial_any: initial minimum (default: sys.maxsize)
            **kwargs: passed through to the underlying node(s)
        Returns:
            tn: the newly created topology node of the operator"""
        tn = self.group_by_agg(key_fun, value_fun, lambda agg_any, value_any: min(agg_any, value_any), min_initial_any, project_fun, **kwargs)
        tn._name_str = "group_by_min_op"
        #
        return tn

    def group_by_avg(self, key_fun, value_fun, project_fun, **kwargs):
        """Average of values per key.
        
        Args:
            key_fun: r -> key_any - function to get the key
            value_fun: r -> value_any - function to get the value to aggregate
            project_fun: (key_any, agg_any) -> r - projection function
            **kwargs: passed through to the underlying node(s)
        Returns:
            tn: the newly created topology node of the operator"""
        def _agg_fun(agg_tuple, any):
            sum_any, count_int = agg_tuple
            return (sum_any + any, count_int + 1)
        #
        def _project_fun(key_any, sum_count_tuple):
            sum_any, count_int = sum_count_tuple
            avg_any = sum_any / count_int if count_int != 0 else 0.0
            return project_fun(key_any, avg_any)
        #
        tn = self.group_by_agg(key_fun, value_fun, _agg_fun, (0, 0), _project_fun, **kwargs)
        tn._name_str = "group_by_avg_op"
        #
        return tn

    def group_by_count(self, key_fun, project_fun, **kwargs):
        """Count records per key.
        
        Args:
            key_fun: r -> key_any - function to get the key
            project_fun: (key_any, agg_any) -> r - projection function
            **kwargs: passed through to the underlying node(s)
        Returns:
            tn: the newly created topology node of the operator"""
        tn = self.group_by_sum(key_fun, lambda _: 1, project_fun, **kwargs)
        tn._name_str = "group_by_count_op"
        #
        return tn

    # Aggregation

    def agg(self, value_fun, agg_fun, agg_initial_any, project_fun, **kwargs):
        """Aggregate values.
        
        Args:
            value_fun: r -> value_any - function to get the value to aggregate
            agg_fun: (agg any, value_any) -> aggregate function; agg_any: running aggregate, value_any: current value
            agg_initial_any: initial aggregate
            project_fun: (key_any, agg_any) -> r - projection function
            **kwargs: passed through to the underlying node(s)
        Returns:
            tn: the newly created topology node of the operator"""
        tn = self.group_by_agg(lambda _: 0, value_fun, agg_fun, agg_initial_any, lambda _, value_any: project_fun(value_any), **kwargs)
        tn._name_str = "agg_op"
        #
        return tn

    def sum(self, value_fun, project_fun=lambda agg_any: agg_any, sum_initial_any=0, **kwargs):
        """Sum values.
        
        Args:
            value_fun: r -> value_any - function to get the value to aggregate
            project_fun: (key_any, agg_any) -> r - projection function
            sum_initial_any: initial sum (default: 0)
            **kwargs: passed through to the underlying node(s)
        Returns:
            tn: the newly created topology node of the operator"""
        tn = self.agg(value_fun, lambda agg_any, value_any: agg_any + value_any, sum_initial_any, project_fun, **kwargs)
        tn._name_str = "sum_op"
        #
        return tn

    def max(self, value_fun, project_fun=lambda agg_any: agg_any, max_initial_any=0, **kwargs):
        """Maximum of values.
        
        Args:
            value_fun: r -> value_any - function to get the value to aggregate
            project_fun: (key_any, agg_any) -> r - projection function
            max_initial_any: initial maximum (default: 0)
            **kwargs: passed through to the underlying node(s)
        Returns:
            tn: the newly created topology node of the operator"""
        tn = self.agg(value_fun, lambda agg_any, value_any: max(agg_any, value_any), max_initial_any, project_fun, **kwargs)
        tn._name_str = "max_op"
        #
        return tn

    def min(self, value_fun, project_fun=lambda agg_any: agg_any, min_initial_any=sys.maxsize, **kwargs):
        """Minimum of values.
        
        Args:
            value_fun: r -> value_any - function to get the value to aggregate
            project_fun: (key_any, agg_any) -> r - projection function
            min_initial_any: initial minimum (default: sys.maxsize)
            **kwargs: passed through to the underlying node(s)
        Returns:
            tn: the newly created topology node of the operator"""
        tn = self.agg(value_fun, lambda agg_any, value_any: min(agg_any, value_any), min_initial_any, project_fun, **kwargs)
        tn._name_str = "min_op"
        #
        return tn
    
    def avg(self, value_fun, project_fun=lambda agg_any: agg_any, **kwargs):
        """Average of values.
        
        Args:
            value_fun: r -> value_any - function to get the value to aggregate
            project_fun: (key_any, agg_any) -> r - projection function
            **kwargs: passed through to the underlying node(s)
        Returns:
            tn: the newly created topology node of the operator"""
        tn = self.group_by_avg(lambda _: 0, value_fun, lambda _, agg_any: project_fun(agg_any), **kwargs)
        tn._name_str = "avg_op"
        #
        return tn

    def count(self, project_fun=lambda agg_any: agg_any, **kwargs):
        """Count records.
        
        Args:
            project_fun: (key_any, agg_any) -> r - projection function
            **kwargs: passed through to the underlying node(s)
        Returns:
            tn: the newly created topology node of the operator"""
        tn = self.sum(lambda _: 1, project_fun, **kwargs)
        tn._name_str = "count_op"
        #
        return tn

    # Distinct

    def distinct(self, **kwargs):
        """Deduplicate.
        
        Args:
            **kwargs: passed through to the underlying node(s)
        Returns:
            tn: the newly created topology node of the operator"""
        def _build_fun(evaluator):
            tn._evaluator = evaluator
            #
            g = ZSetAddition()
            #
            input_nodeId = self._output_nodeId
            #
            liftStreamIntroduction_nodeId = tn.liftStreamIntroduction(g, evaluator, input_nodeId)
            deltaLiftedDeltaLiftedDistinct_nodeId = DeltaLiftedDeltaLiftedDistinct(inner_group=g).connect(evaluator.circuit, (liftStreamIntroduction_nodeId,))
            #
            tn._output_nodeId = deltaLiftedDeltaLiftedDistinct_nodeId
        #
        current_class = type(self)
        tn = current_class("distinct_op", {self}, _build_fun, **kwargs)
        #
        return tn

    # Union

    def union(self, other_tn, **kwargs):
        """Set union of two input streams.
         
        Args:
            other_tn: the other topology node to combine with
            **kwargs: passed through to the underlying node(s)
        Returns:
            tn: the newly created topology node of the operator"""
        def _build_fun(evaluator):
            tn._evaluator = evaluator
            #
            g = ZSetAddition()
            #
            l_input_nodeId = self._output_nodeId
            r_input_nodeId = other_tn._output_nodeId
            #
            l_liftStreamIntroduction_nodeId = tn.liftStreamIntroduction(g, evaluator, l_input_nodeId)
            r_liftStreamIntroduction_nodeId = tn.liftStreamIntroduction(g, evaluator, r_input_nodeId)
            lift2_add_nodeId = Lift2(op=g.add).connect(evaluator.circuit, (l_liftStreamIntroduction_nodeId, r_liftStreamIntroduction_nodeId))
            deltaLiftedDeltaLiftedDistinct_nodeId = DeltaLiftedDeltaLiftedDistinct(inner_group=g).connect(evaluator.circuit, (lift2_add_nodeId,))
            integrate_nodeId = Integrate(group=g).connect(evaluator.circuit, (deltaLiftedDeltaLiftedDistinct_nodeId,))
            #
            tn._output_nodeId = integrate_nodeId
        #
        current_class = type(self)
        tn = current_class("union_op", {self, other_tn}, _build_fun, **kwargs)
        #
        return tn

    # Intersect

    def intersect(self, other_tn, **kwargs):
        """Set intersection of two input streams.
        
        Args:
            other_tn: the other topology node to combine with
            **kwargs: passed through to the underlying node(s)
        Returns:
            tn: the newly created topology node of the operator"""
        tn = self.join_pred(other_tn, lambda l, r: l == r, lambda l, _: l, **kwargs)
        tn._name_str = "intersect_op"
        #
        return tn

    # Minus

    def minus(self, right_tn, **kwargs):
        """Set difference: self minus right_tn.
        
        Args:
            right_tn: the other topology node to subtract
            **kwargs: passed through to the underlying node(s)
        Returns:
            tn: the newly created topology node of the operator"""
        def _build_fun(evaluator):
            tn._evaluator = evaluator
            #
            g = ZSetAddition()
            #
            l_input_nodeId = self._output_nodeId
            r_input_nodeId = right_tn._output_nodeId
            #
            l_liftStreamIntroduction_nodeId = tn.liftStreamIntroduction(g, evaluator, l_input_nodeId)
            r_liftStreamIntroduction_nodeId = tn.liftStreamIntroduction(g, evaluator, r_input_nodeId)
            r_lift1_neg_nodeId = Lift1(f=g.neg).connect(evaluator.circuit, (r_liftStreamIntroduction_nodeId,))
            lift2_add_nodeId = Lift2(op=g.add).connect(evaluator.circuit, (l_liftStreamIntroduction_nodeId, r_lift1_neg_nodeId))
            deltaLiftedDeltaLiftedDistinct_nodeId = DeltaLiftedDeltaLiftedDistinct(inner_group=g).connect(evaluator.circuit, (lift2_add_nodeId,))
            #
            tn._output_nodeId = deltaLiftedDeltaLiftedDistinct_nodeId
        #
        current_class = type(self)
        tn = current_class("minus_op", {self, right_tn}, _build_fun, **kwargs)
        #
        return tn

    ###
    # Expiry
    ###

    def expire(self, ts_fun, expiry_fun, project_fun=lambda r_end_ts_tuple: r_end_ts_tuple[0], **kwargs):
        """Expire records once the maximum timestamp of the messages passes their expiry timestamp.

        Args:
            ts_fun: r -> ts - get timestamp function
            expiry_fun: ts -> expiry ts - get expiry function
            project_fun: (r, end_ts) -> r - projection function (default: lambda r_end_ts_tuple: r_end_ts_tuple[0] i.e., drop the window end timestamp)
            **kwargs: passed through to the underlying node(s)
        Returns:
            tn: the newly created topology node of the operator"""
        def _build_fun(evaluator):
            tn._evaluator = evaluator
            #
            NEG_INF = float("-inf")
            g = ZSetAddition()
            input_nodeId = self._output_nodeId
            #
            def _tag(packed_r):
                r = tn._unpack_fun(packed_r)
                return tn._pack_fun((r, expiry_fun(ts_fun(r))))
            #
            def _ts_fun(packed_r_end_ts_tuple):
                r, _ = tn._unpack_fun(packed_r_end_ts_tuple)
                return ts_fun(r)
            #
            def _expiry_fun(packed_r_end_ts_tuple):
                _, end_ts = tn._unpack_fun(packed_r_end_ts_tuple)
                return end_ts
            #
            def _compute(t, reads, ctx):
                read_input, read_self = reads
                #
                chain = ctx.lattice.factors[0]
                predecessor = chain.predecessor(t[0])
                #
                if predecessor is None:
                    prev_zSet, prev_max_ts_int = g.identity(), NEG_INF
                else:
                    pred_t = (predecessor,) + t[1:]
                    prev_zSet, prev_max_ts_int, _ = read_self(pred_t)
                #
                raw_input_zSet = read_input(t)
                #
                tagged_dict = {}
                for packed_r, w in raw_input_zSet.items():
                    tagged_packed_r = _tag(packed_r)
                    tagged_dict[tagged_packed_r] = tagged_dict.get(tagged_packed_r, 0) + w
                input_zSet = ZSet(tagged_dict)
                #
                input_max_ts_int = max(
                    (_ts_fun(packed_r_end_ts_tuple) for packed_r_end_ts_tuple, w in input_zSet.items() if w > 0),
                    default=None,
                )
                max_ts_int = prev_max_ts_int if input_max_ts_int is None else max(prev_max_ts_int, input_max_ts_int)
                #
                merged_zSet = g.add(prev_zSet, input_zSet)
                #
                new_state_dict = {}
                expired_dict = {}
                #
                for packed_r_end_ts_tuple, w in merged_zSet.items():
                    if w == 0:
                        continue
                    expiry_ts_int = _expiry_fun(packed_r_end_ts_tuple)
                    if expiry_ts_int >= max_ts_int:
                        new_state_dict[packed_r_end_ts_tuple] = w
                    else:
                        expired_dict[packed_r_end_ts_tuple] = -w
                #
                new_state_zSet = ZSet(new_state_dict)
                expired_zSet = ZSet(expired_dict)
                #
                raw_delta_zSet = g.add(input_zSet, expired_zSet)
                #
                projected_dict = {}
                for packed_r_end_ts, w in raw_delta_zSet.items():
                    packed_projected_r = tn._pack_fun(project_fun(tn._unpack_fun(packed_r_end_ts)))
                    projected_dict[packed_projected_r] = projected_dict.get(packed_projected_r, 0) + w
                delta_zSet = ZSet(projected_dict)
                #
                return new_state_zSet, max_ts_int, delta_zSet
            #
            next_nodeId = evaluator.circuit.next_id()
            expire_nodeId = evaluator.circuit.add(
                ProgressFeedback(input=input_nodeId, self_id=next_nodeId, axis=0),
                SimpleNamespace(compute=_compute),
            )
            #
            project_nodeId = Lift1(f=lambda tup: tup[2]).connect(
                evaluator.circuit, (expire_nodeId,))
            #
            tn._output_nodeId = project_nodeId
        #
        current_class = type(self)
        tn = current_class("expire_op", {self}, _build_fun, **kwargs)
        #
        return tn

    ###
    # Time Windows - Assign end of window(s) for a timestamp
    ###

    @staticmethod
    def _assign_tumbling(size_int):
        """Get window end assignment function for tumbling windows of a given size.
        
        Args:
            size_int: window size
        Returns:
            ts -> list(end_ts) - function mapping timestamps to lists of window end timestamps"""
        if size_int <= 0:
            raise ValueError("size_int must be greater than zero")

        def _assign_fun(ts):
            end_ts_list = [(ts // size_int) * size_int + size_int]
            #
            return end_ts_list
        #
        return _assign_fun

    @staticmethod
    def _assign_hopping(size_int, hop_int):
        """Get window end assignment function for hopping windows of a given size and hop size.
        
        Args:
            size_int: window size
            hop_int: hop size between windows; hop_int <= size_int
        Returns:
            ts -> list(end_ts) - function mapping timestamps to lists of window end timestamps"""
        if size_int <= 0:
            raise ValueError("size_int must be greater than zero")
        if hop_int <= 0:
            raise ValueError("hop_int must be greater than zero")
        if hop_int > size_int:
            raise ValueError("hop_int must not exceed size_int")

        def _assign_fun(ts):
            first_end_ts = (ts // hop_int) * hop_int + hop_int
            #
            last_end_ts = ((ts + size_int) // hop_int) * hop_int
            end_ts_list = [end_ts
                           for end_ts in range(first_end_ts, last_end_ts + hop_int, hop_int)
                           if end_ts >= size_int]
            #
            return end_ts_list
        #
        return _assign_fun

    @staticmethod
    def _assign_cumulative(size_int, step_int):
        """Get window end assignment function for cumulative windows of a given size and step size.
        
        Args:
            size_int: positive window size divisible by step_int
            step_int: positive step size between windows
        Returns:
            ts -> list(end_ts) - function mapping timestamps to lists of window end timestamps
        Raises:
            ValueError: if either value is nonpositive or size_int is not divisible by step_int"""
        if size_int <= 0:
            raise ValueError("size_int must be greater than zero")
        if step_int <= 0:
            raise ValueError("step_int must be greater than zero")
        if size_int % step_int:
            raise ValueError("step_int must divide size_int evenly")

        def _assign_fun(ts):
            cumulative_start_ts = (ts // size_int) * size_int
            cumulative_end_ts = cumulative_start_ts + size_int
            #
            first_step_end_ts = (ts // step_int) * step_int + step_int
            end_ts_list = [step_end_ts
                          for step_end_ts in range(first_step_end_ts, cumulative_end_ts + step_int, step_int)
                          if step_end_ts <= cumulative_end_ts]
            #
            return end_ts_list
        #
        return _assign_fun

    @staticmethod
    def _assign_sliding(size_int):
        """Get window end assignment function for sliding windows of a given size.
         
        Args:
            size_int: window size
        Returns:
            ts -> list(end_ts) - function mapping timestamps to lists of window end timestamps"""
        if size_int <= 0:
            raise ValueError("size_int must be greater than zero")

        def _assign_fun(ts):
            end_ts_list = [ts + size_int]
            #
            return end_ts_list
        #
        return _assign_fun

    @staticmethod
    def _assign_session(max_session_int):
        """Get the expiry grid used to retain records for session windows.
        
        Args:
            max_session_int: maximum interval used for session-state retention
        Returns:
            ts -> list(end_ts) - function mapping timestamps to lists of window end timestamps"""
        return TopologyNode._assign_tumbling(max_session_int)

    ###
    # Timw Windows - Expiry
    ###

    def _expire_assigned_windows(self, ts_fun, assign_fun, lateness_int,
                                 retention_buffer_int=0, **kwargs):
        """Expire records after their latest assigned end and retention buffer."""
        return self.expire(
            ts_fun,
            lambda ts: max(assign_fun(ts)) + retention_buffer_int + lateness_int,
            **kwargs,
        )

    def expire_tumbling(self, ts_fun, size_int, lateness_int=0, **kwargs):
        """Expire records once past their tumbling window.
        
        Args:
            ts_fun: r -> ts - get timestamp function
            size_int: window size
            lateness_int: allowed lateness
            **kwargs: passed through to the underlying node(s)
        Returns:
            tn: the newly created topology node of the operator"""
        return self._expire_assigned_windows(
            ts_fun,
            TopologyNode._assign_tumbling(size_int),
            lateness_int,
            retention_buffer_int=size_int,
            **kwargs,
        )

    def expire_hopping(self, ts_fun, size_int, hop_int, lateness_int=0, **kwargs):
        """Expire records once past their latest hopping window.
        
        Args:
            ts_fun: r -> ts - get timestamp function
            size_int: window size
            hop_int: hop between windows, hop_int <= size_int
            lateness_int: allowed lateness
            **kwargs: passed through to the underlying node(s)
        Returns:
            tn: the newly created topology node of the operator"""
        return self._expire_assigned_windows(
            ts_fun,
            TopologyNode._assign_hopping(size_int, hop_int),
            lateness_int,
            retention_buffer_int=size_int,
            **kwargs,
        )

    def expire_cumulative(self, ts_fun, size_int, step_int, lateness_int=0, **kwargs):
        """Expire records once past their cumulative window.
        
        Args:
            ts_fun: r -> ts - get timestamp function
            size_int: window size
            step_int: step size between windows
            lateness_int: allowed lateness
            **kwargs: passed through to the underlying node(s)
        Returns:
            tn: the newly created topology node of the operator"""
        return self._expire_assigned_windows(
            ts_fun,
            TopologyNode._assign_cumulative(size_int, step_int),
            lateness_int,
            retention_buffer_int=size_int,
            **kwargs,
        )

    
    def expire_sliding(self, ts_fun, size_int, lateness_int=0, **kwargs):
        """Expire records once past their own sliding window.
        
        Args:
            ts_fun: r -> ts - get timestamp function
            size_int: window size
            lateness_int: allowed lateness
            **kwargs: passed through to the underlying node(s)
        Returns:
            tn: the newly created topology node of the operator"""
        return self._expire_assigned_windows(
            ts_fun,
            TopologyNode._assign_sliding(size_int),
            lateness_int,
            **kwargs,
        )

    def expire_session(self, ts_fun, max_session_int, lateness_int=0, **kwargs):
        """Expire records once past their session boundary.
         
        Args:
            ts_fun: r -> ts - get timestamp function
            max_session_int: grid size used internally while bucketing session windows
            lateness_int: allowed lateness
            **kwargs: passed through to the underlying node(s)
        Returns:
            tn: the newly created topology node of the operator"""
        return self._expire_assigned_windows(
            ts_fun,
            TopologyNode._assign_session(max_session_int),
            lateness_int,
            **kwargs,
        )

    ###
    # Time Windows - Group By + Agg
    ###

    def __group_by_agg_aligned(self, ts_fun, assign_fun, key_fun, agg_fun, agg_initial_any, project_fun, **kwargs):
        """Shared grid-window aggregation: assign to window(s), group, fold.

        Args:
            ts_fun: r -> ts - get timestamp function
            assign_fun: ts -> list(end_ts) - assign window end timestamps
            key_fun: r -> key_any - grouping key function
            agg_fun: (agg any, r_any) -> agg_any - aggregate function
            agg_initial_any: initial aggregate
            project_fun: agg_r -> r - projection function
            **kwargs: passed through to the underlying node(s)
        Returns:
            tn: the newly created topology node of the operator"""
        _project_fun = lambda by_r_end_ts_tuple, agg_r: (project_fun(by_r_end_ts_tuple[0], agg_r), by_r_end_ts_tuple[1])
        #
        tn = (
            self
            .flatmap(lambda r: [(r, end_ts) for end_ts in assign_fun(ts_fun(r))], **kwargs)
            .group_by_agg(
                lambda r_end_ts_tuple: (key_fun(r_end_ts_tuple[0]), r_end_ts_tuple[1]),
                lambda r_end_ts_tuple: r_end_ts_tuple[0],
                agg_fun,
                agg_initial_any,
                _project_fun,
                **kwargs)
        )
        #
        return tn

    def _group_by_agg_aligned_triggered(self, ts_fun, assign_fun, key_fun, agg_fun,
                                        agg_initial_any, project_fun, trigger_fun,
                                        trigger_project_fun, positive_only_bool, **kwargs):
        """Build and trigger one of the fixed-grid window aggregations."""
        aggregate_tn = self.__group_by_agg_aligned(
            ts_fun, assign_fun, key_fun, agg_fun, agg_initial_any, project_fun, **kwargs
        )
        return aggregate_tn._trigger(
            self, ts_fun, trigger_fun, trigger_project_fun, positive_only_bool, **kwargs
        )

    #

    def _group_by_agg_sliding(self, ts_fun, size_int, key_fun, agg_fun, agg_initial_any, project_fun, **kwargs):
        """Aggregate per key over overlapping, per-r sliding windows.
        
        Args:
            ts_fun: r -> ts - get timestamp function
            size_int: window size
            key_fun: r -> key_any - grouping key function
            agg_fun: (agg any, r_any) -> agg_any - aggregate function
            agg_initial_any: initial aggregate
            project_fun: agg_r -> r - projection function
            **kwargs: passed through to the underlying node(s)
        Returns:
            tn: the newly created topology node of the operator"""
        if size_int <= 0:
            raise ValueError("size_int must be greater than zero")

        def insert_record(agg_r, r):
            ts = ts_fun(r)
            r_list = agg_r["candidates"]
            windows_dict = agg_r["windows"]
            #
            r_list.append(r)
            #
            for start_ts, window_dict in windows_dict.items():
                if start_ts <= ts < start_ts + size_int:
                    window_dict["members"].append(r)
                    window_dict["agg"] = agg_fun(window_dict["agg"], r)
            #
            if ts not in windows_dict:
                member_r_list = [r for r in r_list if ts <= ts_fun(r) < ts + size_int]
                agg_any = agg_initial_any
                for member_r in member_r_list:
                    agg_any = agg_fun(agg_any, member_r)
                windows_dict[ts] = {"members": member_r_list, "agg": agg_any}
            #
            return {"candidates": r_list, "windows": windows_dict}
        #
        def _flatmap_fun(key_any_agg_r_tuple):
            key_any, agg_r = key_any_agg_r_tuple
            return [(project_fun(key_any, wd["agg"]), int(start_str) + size_int) for start_str, wd in agg_r["windows"].items()]
        #
        tn = (
            self
            .group_by_agg(
                key_fun,
                lambda r: r,
                insert_record,
                {"candidates": [], "windows": {}},
                lambda key_any, agg_r: (key_any, agg_r),
                **kwargs
            )
            .flatmap(_flatmap_fun, **kwargs)
        )
        return tn

    #

    def _group_by_agg_session(self, ts_fun, gap_int, key_fun, agg_fun, agg_initial_any, project_fun, **kwargs):
        """Aggregate per key over merging session windows.
        
        Args:
            ts_fun: r -> ts - get timestamp function
            gap_int: gap size
            key_fun: r -> key_any - grouping key function
            agg_fun: (agg any, r_any) -> agg_any - aggregate function
            agg_initial_any: initial aggregate
            project_fun: agg_r -> r - projection function
            **kwargs: passed through to the underlying node(s)
        Returns:
            tn: the newly created topology node of the operator"""
        def insert_session(r, session_dict_list):
            ts = ts_fun(r)
            #
            left_session_dict = next((session_dict 
                                      for session_dict in session_dict_list 
                                      if session_dict["start"] - gap_int <= ts <= session_dict["last_ts"] + gap_int), None)
            #
            if left_session_dict:
                left_session_dict["records"].append(r)
                left_session_dict["start"] = min(left_session_dict["start"], ts)
                left_session_dict["last_ts"] = max(left_session_dict["last_ts"], ts)
                left_session_dict["agg"] = agg_fun(left_session_dict["agg"], r)
                #
                right_session_dict = next((session_dict 
                                           for session_dict in session_dict_list 
                                           if session_dict != left_session_dict 
                                           and session_dict["start"] - gap_int <= left_session_dict["last_ts"] + gap_int 
                                           and left_session_dict["start"] - gap_int <= session_dict["last_ts"]), None)
                if right_session_dict:
                    left_session_dict["records"].extend(right_session_dict["records"])
                    left_session_dict["start"] = min(left_session_dict["start"], right_session_dict["start"])
                    left_session_dict["last_ts"] = max(left_session_dict["last_ts"], right_session_dict["last_ts"])
                    #
                    left_session_dict["records"].sort(key=ts_fun)
                    #                    
                    agg_any = agg_initial_any.copy()
                    for r in left_session_dict["records"]:
                        agg_any = agg_fun(agg_any, r)
                    left_session_dict["agg"] = agg_any
                    #
                    session_dict_list.remove(right_session_dict)
            else:
                session_dict_list.append({
                    "start": ts,
                    "last_ts": ts,
                    "records": [r],
                    "agg": agg_fun(agg_initial_any.copy(), r)
                })
            #
            session_dict_list.sort(key=lambda session_dict: session_dict["start"])
            #
            return session_dict_list
        #
        def _flatmap_fun(key_any_agg_any_session_end_ts_tuple_list):
            return [(project_fun(key_any_agg_any_session_end_ts_tuple_list[0], agg_any_session_end_ts_tuple[0]), agg_any_session_end_ts_tuple[1])
                    for agg_any_session_end_ts_tuple in key_any_agg_any_session_end_ts_tuple_list[1]]
        #
        tn = (
            self
            .group_by_agg(
                key_fun,
                lambda r: r,
                lambda agg_r, r:
                {"sessions": (session_dict_list := insert_session(r, agg_r.get("sessions", []))),
                 "output": [(session_dict["agg"], session_dict["last_ts"] + gap_int) for session_dict in session_dict_list]},
                {"sessions": [], "output": []},
                lambda by, agg_r: (by, agg_r["output"]),
                **kwargs
            )
            .flatmap(_flatmap_fun, **kwargs)
        )
        return tn

    ###
    # Time Windows - Trigger
    ###

    def _trigger(self, time_tn, ts_fun, trigger_fun=lambda r_end_ts_tuple, latest_ts: latest_ts >= r_end_ts_tuple[1], project_fun=lambda r_end_ts_tuple: {**r_end_ts_tuple[0], "window_end": r_end_ts_tuple[1]}, positive_only_bool=True, **kwargs):
        """Emit a window's result once the watermark passes its end.
        
        Args:
            time_tn: node whose ts drive the watermark used for triggering
            ts_fun: r -> ts function
            trigger_fun: ((r, end ts), latest ts) -> bool, predicate to trigger the emission of a window (default: lambda r_end_ts_tuple, latest_ts: latest_ts >= r_end_ts_tuple[1])
            project_fun: (r, end_ts) -> projection function (default: lambda r_end_ts_tuple: {**r_end_ts_tuple[0], "window_end": r_end_ts_tuple[1]})
            positive_only_bool: if True, suppress retractions (w <= 0) from the output (default: True)
            **kwargs: passed through to the underlying node(s)
        Returns:
            tn: the newly created topology node of the operator"""
        trigger_tn = (
            self
            .join_pred(time_tn.max(ts_fun, **kwargs),
                  lambda r_end_ts_tuple, latest_ts: trigger_fun(r_end_ts_tuple, latest_ts),
                  lambda r_end_ts_tuple, _: project_fun(r_end_ts_tuple),
                  **kwargs)
        )
        trigger_tn = trigger_tn._filter(lambda _, w: w > 0, **kwargs) if positive_only_bool else trigger_tn
        #
        return trigger_tn

    ###
    # Time Windows - {Group By, Trigger}
    ###

    def group_by_agg_window(self, ts_fun, key_fun, agg_fun, agg_initial_any,
                            project_fun, **kwargs):
        """Aggregate with the window type configured on one upstream source.

        ``ts_fun`` remains explicit because aggregation may use a different
        timestamp from source expiry. Window type and parameters come from the
        source's ``Tumbling``, ``Hopping``, ``Cumulative``, ``Sliding``, or
        ``Session`` configuration. The matching explicit operator can be used
        when a different window is needed.

        Args:
            ts_fun: record -> event timestamp for this aggregation
            key_fun: record -> grouping key
            agg_fun: (aggregate, record) -> aggregate
            agg_initial_any: initial aggregate value
            project_fun: (key, aggregate) -> output record
            **kwargs: forwarded to the selected explicit window operator
        Raises:
            ValueError: if no upstream source has a window, or if more than
                one upstream source defines a window.
        """
        window_sources = [
            (source_str, source_tn._source_expiry)
            for source_str, source_tn in self.get_source_nodes().items()
            if isinstance(source_tn._source_expiry,
                          (Tumbling, Hopping, Cumulative, Sliding, Session))
        ]
        if not window_sources:
            raise ValueError("group_by_agg_window requires one upstream window source")
        if len(window_sources) > 1:
            source_names = sorted(source_str for source_str, _ in window_sources)
            raise ValueError(
                "group_by_agg_window is ambiguous; upstream window sources: "
                f"{source_names}"
            )

        _, window = window_sources[0]
        if isinstance(window, Tumbling):
            return self.group_by_agg_tumbling(
                ts_fun, window.size_int, key_fun, agg_fun, agg_initial_any,
                project_fun, **kwargs,
            )
        if isinstance(window, Hopping):
            return self.group_by_agg_hopping(
                ts_fun, window.size_int, window.hop_int, key_fun, agg_fun,
                agg_initial_any, project_fun, **kwargs,
            )
        if isinstance(window, Cumulative):
            return self.group_by_agg_cumulative(
                ts_fun, window.size_int, window.step_int, key_fun, agg_fun,
                agg_initial_any, project_fun, **kwargs,
            )
        if isinstance(window, Sliding):
            if "trigger_fun" in kwargs:
                raise TypeError("sliding windows do not support trigger_fun")
            return self.group_by_agg_sliding(
                ts_fun, window.size_int, key_fun, agg_fun, agg_initial_any,
                project_fun, **kwargs,
            )
        return self.group_by_agg_session(
            ts_fun, window.gap_int, key_fun, agg_fun, agg_initial_any,
            project_fun, **kwargs,
        )

    def group_by_agg_tumbling(self, ts_fun, size_int, key_fun, agg_fun, agg_initial_any, project_fun, trigger_fun=lambda r_end_ts_tuple, latest_ts: latest_ts >= r_end_ts_tuple[1], trigger_project_fun=lambda r_end_ts_tuple: {**r_end_ts_tuple[0], "window_end": r_end_ts_tuple[1]}, trigger_positive_only_bool=True, **kwargs):
        """Tumbling window aggregation, emitted once each window closes or using a custom trigger function.
        
        Args:
            ts_fun: r -> ts - get timestamp function
            size_int: window size
            key_fun: r -> key_any - grouping key function
            agg_fun: (agg_r, r) -> agg_r - aggregate function
            agg_initial_any: initial aggregate
            project_fun: key_any, agg_r -> r - group_by_agg projection function
            trigger_fun: ((r, end ts), latest ts) -> bool, predicate to trigger the emission of a window (default: lambda r_end_ts_tuple, latest_ts: latest_ts >= r_end_ts_tuple[1])
            trigger_project_fun: (r, end_ts) -> trigger projection function (default: lambda r_end_ts_tuple: {**r_end_ts_tuple[0], "window_end": r_end_ts_tuple[1]})
            positive_only_bool: if True, suppress retractions (w <= 0) from the output (default: True)
            **kwargs: passed through to the underlying node(s)
        Returns:
            tn: the newly created topology node of the operator"""
        return self._group_by_agg_aligned_triggered(
            ts_fun,
            TopologyNode._assign_tumbling(size_int),
            key_fun,
            agg_fun,
            agg_initial_any,
            project_fun,
            trigger_fun,
            trigger_project_fun,
            trigger_positive_only_bool,
            **kwargs,
        )

    #

    def group_by_agg_hopping(self, ts_fun, size_int, hop_int, key_fun, agg_fun, agg_initial_any, project_fun, trigger_fun=lambda r_end_ts_tuple, latest_ts: latest_ts >= r_end_ts_tuple[1], trigger_project_fun=lambda r_end_ts_tuple: {**r_end_ts_tuple[0], "window_end": r_end_ts_tuple[1]}, trigger_positive_only_bool=True, **kwargs):
        """Hopping window aggregation, emitted once each window closes or using a custom trigger function.
        
        Args:
            ts_fun: r -> ts - get timestamp function
            size_int: window size
            hop_int: hop size
            key_fun: r -> key_any - grouping key function
            agg_fun: (agg_r, r) -> agg_r - aggregate function
            agg_initial_any: initial aggregate
            project_fun: key_any, agg_r -> r - group_by_agg projection function
            trigger_fun: ((r, end ts), latest ts) -> bool, predicate to trigger the emission of a window (default: lambda r_end_ts_tuple, latest_ts: latest_ts >= r_end_ts_tuple[1])
            trigger_project_fun: (r, end_ts) -> trigger projection function (default: lambda r_end_ts_tuple: {**r_end_ts_tuple[0], "window_end": r_end_ts_tuple[1]})
            positive_only_bool: if True, suppress retractions (w <= 0) from the output (default: True)
            **kwargs: passed through to the underlying node(s)
        Returns:
            tn: the newly created topology node of the operator"""
        return self._group_by_agg_aligned_triggered(
            ts_fun,
            TopologyNode._assign_hopping(size_int, hop_int),
            key_fun,
            agg_fun,
            agg_initial_any,
            project_fun,
            trigger_fun,
            trigger_project_fun,
            trigger_positive_only_bool,
            **kwargs,
        )

    #

    def group_by_agg_cumulative(self, ts_fun, size_int, step_int, key_fun, agg_fun, agg_initial_any, project_fun, trigger_fun=lambda r_end_ts_tuple, latest_ts: latest_ts >= r_end_ts_tuple[1], trigger_project_fun=lambda r_end_ts_tuple: {**r_end_ts_tuple[0], "window_end": r_end_ts_tuple[1]}, trigger_positive_only_bool=True, **kwargs):
        """Cumulative window aggregation, emitted once each window closes or using a custom trigger function.
        
        Args:
            ts_fun: r -> ts - get timestamp function
            size_int: window size
            step_int: step size
            key_fun: r -> key_any - grouping key function
            agg_fun: (agg_r, r) -> agg_r - aggregate function
            agg_initial_any: initial aggregate
            project_fun: key_any, agg_r -> r - group_by_agg projection function
            trigger_fun: ((r, end ts), latest ts) -> bool, predicate to trigger the emission of a window (default: lambda r_end_ts_tuple, latest_ts: latest_ts >= r_end_ts_tuple[1])
            trigger_project_fun: (r, end_ts) -> trigger projection function (default: lambda r_end_ts_tuple: {**r_end_ts_tuple[0], "window_end": r_end_ts_tuple[1]})
            positive_only_bool: if True, suppress retractions (w <= 0) from the output (default: True)
            **kwargs: passed through to the underlying node(s)
        Returns:
            tn: the newly created topology node of the operator"""
        return self._group_by_agg_aligned_triggered(
            ts_fun,
            TopologyNode._assign_cumulative(size_int, step_int),
            key_fun,
            agg_fun,
            agg_initial_any,
            project_fun,
            trigger_fun,
            trigger_project_fun,
            trigger_positive_only_bool,
            **kwargs,
        )

    #

    def group_by_agg_sliding(self, ts_fun, size_int, key_fun, agg_fun, agg_initial_any, project_fun, trigger_project_fun=lambda r_end_ts_tuple: {**r_end_ts_tuple[0], "window_end": r_end_ts_tuple[1]}, trigger_positive_only_bool=True, **kwargs):
        """Maintain overlapping windows starting at each observed event timestamp.

        Emit aggregate updates as records arrive; the window end is included in
        each output, but this operator does not wait for that end to pass.
        
        Args:
            ts_fun: r -> ts - get timestamp function
            size_int: window size
            key_fun: r -> key_any - grouping key function
            agg_fun: (agg_r, r) -> agg_r - aggregate function
            agg_initial_any: initial aggregate
            project_fun: key_any, agg_r -> r - group_by_agg projection function
            trigger_project_fun: (r, end_ts) -> output projection function
            positive_only_bool: if True, suppress retractions (w <= 0) from the output (default: True)
            **kwargs: passed through to the underlying node(s)
        Returns:
            tn: the newly created topology node of the operator"""
        group_by_agg_tn = self._group_by_agg_sliding(ts_fun,
                                                     size_int,
                                                     key_fun,
                                                     agg_fun,
                                                     agg_initial_any,
                                                     project_fun,
                                                     **kwargs)
        trigger_tn = group_by_agg_tn.map(trigger_project_fun, **kwargs)
        #
        trigger_tn = trigger_tn._filter(lambda _, w: w > 0, **kwargs) if trigger_positive_only_bool else trigger_tn
        #
        return trigger_tn
    
    #

    def group_by_agg_session(self, ts_fun, gap_int, key_fun, agg_fun, agg_initial_any, project_fun, trigger_fun=lambda r_end_ts_tuple, latest_ts: latest_ts >= r_end_ts_tuple[1], trigger_project_fun=lambda r_end_ts_tuple: {**r_end_ts_tuple[0], "window_end": r_end_ts_tuple[1]}, trigger_positive_only_bool=True, **kwargs):
        """Session window aggregation, emitted once each session closes or using a custom trigger function.
        
        Args:
            ts_fun: r -> ts - get timestamp function
            gap_int: maximum gap between events in the same session
            key_fun: r -> key_any - grouping key function
            agg_fun: (agg_r, r) -> agg_r - aggregate function
            agg_initial_any: initial aggregate
            project_fun: key_any, agg_r -> r - group_by_agg projection function
            trigger_fun: ((r, end ts), latest ts) -> bool, predicate to trigger the emission of a window (default: lambda r_end_ts_tuple, latest_ts: latest_ts >= r_end_ts_tuple[1])
            trigger_project_fun: (r, end_ts) -> trigger projection function (default: lambda r_end_ts_tuple: {**r_end_ts_tuple[0], "window_end": r_end_ts_tuple[1]})
            positive_only_bool: if True, suppress retractions (w <= 0) from the output (default: True)
            **kwargs: passed through to the underlying node(s)
        Returns:
            tn: the newly created topology node of the operator"""
        group_by_agg_tn = (
            self
            ._group_by_agg_session(ts_fun,
                                   gap_int,
                                   key_fun, 
                                   agg_fun,
                                   agg_initial_any,
                                   project_fun,
                                   **kwargs)
        )
        #
        trigger_tn = group_by_agg_tn._trigger(self,
                                             ts_fun,
                                             trigger_fun,
                                             trigger_project_fun,
                                             trigger_positive_only_bool,
                                             **kwargs)
        #
        return trigger_tn

    ###
    # Compact
    ###

    def compact(self, key_fun=lambda r: r["key"], is_deletion_fun=lambda r: r["value"] is None, **kwargs):
        """Compact a changelog stream (inserts/updates/deletes per key) down to the latest value per key, retracting the previous value whenever a new value (or a deletion) arrives for that key.

        Args:
            key_fun: r -> key - the key to compact on (default: lambda r: r["key"])
            is_deletion_fun: r -> bool - True if r represents a delete (default: r["value"] is None, aka Kafka tombstone messages)
            **kwargs: passed through to the underlying node(s)
        Returns:
            tn: the newly created topology node of the operator"""
        def _build_fun(evaluator):
            tn._evaluator = evaluator
            #
            input_nodeId = self._output_nodeId
            #
            def _key_fun(packed_r):
                r = tn._unpack_fun(packed_r)
                return tn._pack_fun(key_fun(r))
            #
            def _compute(t, reads, ctx):
                read_input, read_self = reads
                #
                chain = ctx.lattice.factors[0]
                predecessor = chain.predecessor(t[0])
                #
                if predecessor is None:
                    prev_state_dict = {}
                else:
                    pred_t = (predecessor,) + t[1:]
                    prev_state_dict, _ = read_self(pred_t)
                #
                input_zSet = read_input(t)
                #
                new_state_dict = dict(prev_state_dict)
                delta_dict = {}
                #
                for packed_r, w in input_zSet.items():
                    if w <= 0:
                        continue
                    #
                    key_packed = _key_fun(packed_r)
                    r = tn._unpack_fun(packed_r)
                    #
                    old_packed_r = new_state_dict.get(key_packed)
                    if old_packed_r is not None:
                        delta_dict[old_packed_r] = delta_dict.get(old_packed_r, 0) - 1
                        del new_state_dict[key_packed]
                    #
                    if not is_deletion_fun(r):
                        new_state_dict[key_packed] = packed_r
                        delta_dict[packed_r] = delta_dict.get(packed_r, 0) + 1
                #
                delta_zSet = ZSet({k: w for k, w in delta_dict.items() if w != 0})
                #
                return new_state_dict, delta_zSet
            #
            next_nodeId = evaluator.circuit.next_id()
            upsert_nodeId = evaluator.circuit.add(
                ProgressFeedback(input=input_nodeId, self_id=next_nodeId, axis=0),
                SimpleNamespace(compute=_compute),
            )
            #
            project_nodeId = Lift1(f=lambda tup: tup[1]).connect(evaluator.circuit, (upsert_nodeId,))
            #
            tn._output_nodeId = project_nodeId
        #
        current_class = type(self)
        tn = current_class("compact_op", {self}, _build_fun, **kwargs)
        #
        return tn

    ###
    # Operator utils
    ###

    @staticmethod
    def liftStreamIntroduction(g, evaluator, nodeId):
        """Lift a pydbsp node if necessary.
        
        Args:
            g: ZSetAddition group used to combine Z-sets
            evaluator: pydbsp Evaluator running the circuit
            nodeId: node ID to lift into the circuit
        Returns:
            nodeId: the same pydbsp node (if already lifted) or the lifted pydbsp node"""
        return nodeId if evaluator.frontiers()[nodeId].lattice.nestedness == 2 else LiftStreamIntroduction(group=g).connect(evaluator.circuit, (nodeId,))

    ###
    # Sources and sinks
    ###

    @staticmethod
    def source(source_str, expiry=None, filler_fun=None, **kwargs):
        """Create a named input source node.
        
        Args:
            source_str: name of the input source
            expiry: optional Expiry configuration; its operator is inserted
                directly after the source
            filler_fun: optional ``ts -> source_record`` function used by
                window expiry configurations to advance event time
            **kwargs: passed through to the underlying node(s)
        Returns:
            tn: the source node, or its expiry operator when configured"""
        if expiry is not None and not isinstance(expiry, Expiry):
            raise TypeError("expiry must be an Expiry instance or None")
        if filler_fun is not None and not callable(filler_fun):
            raise TypeError("filler_fun must be callable or None")

        def _build_fun(evaluator):
            tn._evaluator = evaluator
            #
            input_nodeId = Input(frontier=Antichain(dbsp_time(1))).connect(evaluator.circuit, ())
            #
            tn._output_nodeId = input_nodeId
        #
        tn = TopologyNode(f"source_{source_str}", {}, _build_fun, **kwargs)
        tn._source_str = source_str
        tn._source_expiry = expiry
        tn._filler_fun = filler_fun
        #
        if expiry is None:
            return tn
        expiry_tn = expiry.add_expire_node(tn)
        expiry_tn._source_input_tn = tn
        return expiry_tn

    def sink(self, sink_str):
        """Mark this node as a named output sink.
        
        Args:
            sink_str: name of the output sink
        Returns:
            tn: the marked topologynode"""
        self._sink_str = sink_str
        #
        return self

    #

    @staticmethod
    def _merge_sinks(*sink_tn_tuple):
        """Merge sinks.
        
        Args:
            *sink_tn_tuple: one or more sink tn to merge
        Returns:
            built_tn: the built topology node after the sink merge step"""
        sink_str_sink_tn_tuple_list = [(sink_tn._sink_str, sink_tn) for sink_tn in sink_tn_tuple if sink_tn._sink_str is not None]
        if sink_str_sink_tn_tuple_list == []:
            if len(sink_tn_tuple) == 1:
                return sink_tn_tuple[0]
            else:
                raise Exception("Cannot build multiple non-sink nodes.")
        #
        head_sink_str_sink_tn_tuple, *tail_sink_str_sink_tn_tuple_list = sink_str_sink_tn_tuple_list
        #
        head_sink_str, head_sink_tn = head_sink_str_sink_tn_tuple
        merged_tn = head_sink_tn.map(lambda r: (head_sink_str, r))
        merged_tn._name_str = f"sink_{head_sink_str}"
        #
        # We need this little factory to avoid unwanted variable shadowing for sink_str in the loop below.
        def get_map_fun(sink_str):
            return lambda r: (sink_str, r)
        #
        for sink_str, sink_tn in tail_sink_str_sink_tn_tuple_list:
            map_tn = sink_tn.map(get_map_fun(sink_str))
            map_tn._name_str = f"sink_{sink_str}"
            merged_tn = merged_tn.merge(map_tn)
        #
        sink_str_list = [sink_str for sink_str, _ in sink_str_sink_tn_tuple_list]
        merged_tn._sink_str_list = sink_str_list
        #
        return merged_tn

    def _create_evaluator(self):
        """Create a pydbsp evaluator for the topology node.
        
        Returns:
            evaluator: the newly created pydbsp evaluator of the topology"""
        evaluator = Evaluator(
            circuit=Circuit(),
            storage=DictStorage(),
            ctx=ComputeCtx(lattice=dbsp_time(2)),
            group=ZSetAddition())
        #
        return evaluator

    @staticmethod
    def build(*sink_tn_tuple):
        """Build: Merge the sinks and build the pydbsp circuit for the topology.
        
        Args:
            *sink_tn_tuple: one or more sink tn to build
        Returns:
            built_tn: the built topology node"""
        if sink_tn_tuple is None:
            raise Exception("At least one sink node required.")
        #
        merged_tn = TopologyNode._merge_sinks(*sink_tn_tuple)
        #
        def _reset_fun():
            evaluator = merged_tn._create_evaluator()
            #
            merged_tn.__foreach(lambda tn: tn._build_fun(evaluator))
            for source_tn in merged_tn.get_source_nodes().values():
                source_tn.max_seen_ts_int = None
                source_tn._pending_window_ends.clear()
        #
        _reset_fun()
        #
        merged_tn._reset_fun = _reset_fun
        #
        built_tn = merged_tn
        #
        return built_tn

    def reset(self):
        """Rebuild the circuit from scratch, clearing all state."""
        if self._reset_fun is None:
            raise Exception("Not built yet.")
        #
        self._reset_fun()

    # Input

    def push(self, source_str_input_any_list_dict):
        """Feed new input records(/weights) into one or more named sources.
        
        Args:
            source_str_input_any_list_dict: a dictionary mapping source names to input lists to push"""
        source_str_source_tn_dict = self.get_source_nodes()
        #
        for source_str, source_tn in source_str_source_tn_dict.items():
            input_any_list = source_str_input_any_list_dict.get(source_str, [])
            #
            input_nodeId = source_tn._output_nodeId
            #
            zSet = source_tn._to_zSet_fun(input_any_list, self._pack_fun)
            #
            self._evaluator.push(input_nodeId, zSet)

    @staticmethod
    def _from_records(r_w_tuple_list, pack_fun):
        """Pack (r, w) pairs into a Z-set.
        
        Args:
            r_w_tuple_list: list of (r, w) tuples
            pack_fun: function serializing a r to bytes
        Returns:
            zSet: the Z-set"""
        zSet = ZSet({pack_fun(r): w for r, w in r_w_tuple_list})
        #
        return zSet

    @staticmethod
    def from_records(r_list, pack_fun):
        """Pack plain r (implicit w=1) into a Z-set.
        
        Args:
            r_list: list of plain r
            pack_fun: function serializing a r to bytes
        Return:
            zSet: the Z-set"""
        zSet = ZSet({pack_fun(r): 1 for r in r_list})
        #
        return zSet

    @staticmethod
    def from_debezium(m_list, pack_fun):
        """Pack Debezium change events into a Z-set.
        
        Args:
            m_list: list of Kafka-style m dicts
            pack_fun: function serializing a r to bytes
        Return:
            zSet: the Z-set"""
        inner_dict = {}
        for m in m_list:
            if m["value"]["op"] == "c":
                insert_m = copy.deepcopy(m)
                insert_m["value"] = m["value"]["after"]
                #
                inner_dict[pack_fun(insert_m)] = 1
            elif m["value"]["op"] == "u":
                delete_m = copy.deepcopy(m)
                insert_m = copy.deepcopy(m)
                #
                delete_m["value"] = m["value"]["before"]
                insert_m["value"] = m["value"]["after"]
                #
                inner_dict[pack_fun(delete_m)] = -1
                inner_dict[pack_fun(insert_m)] = 1
            elif m["value"]["op"] == "d":
                delete_m = copy.deepcopy(m)
                delete_m["value"] = m["value"]["before"]
                #
                inner_dict[pack_fun(delete_m)] = -1
        #
        return ZSet(inner_dict)
    
    def to_zSet(self, to_zSet_fun):
        """Set the function used to convert input into a Z-set.
        
        Args:
            to_zSet_fun: function converting pushed input into a Z-set
        Return:
            tn: the modified topology node"""
        self._to_zSet_fun = to_zSet_fun
        if self._source_input_tn is not None:
            self._source_input_tn._to_zSet_fun = to_zSet_fun
        #
        return self
    
    # Output

    def latest(self, gc_bool=True):
        """Process the input up to now and return the resulting latest output, optionally garbage-collecting the state.
        
        Args:
            gc_bool: if True, garbage-collect the state after processing (default = True)
        Return:
            output_any: the latest output"""
        zSet = self._evaluator.latest(self._output_nodeId)
        #
        if gc_bool:
            self._evaluator.compact()
        #
        unpacked_zSet = [(self._unpack_fun(packed_r), w) for packed_r, w in zSet.items()]
        #
        if self._sink_str_list is None:
            output_any = self._from_zSet_fun(unpacked_zSet)
        else:
            sink_str_unpacked_r_w_tuple_list_dict = {sink_str: [] for sink_str in self._sink_str_list}
            for (sink_str, unpacked_r), w in unpacked_zSet:
                sink_str_unpacked_r_w_tuple_list_dict[sink_str].append((unpacked_r, w))
            #
            output_any = {sink_str: self._from_zSet_fun(unpacked_r_w_tuple_list) for sink_str, unpacked_r_w_tuple_list in sink_str_unpacked_r_w_tuple_list_dict.items()}
        #
        return output_any

    def from_zSet(self, from_zSet_fun):
        """Set the function used to convert a Z-set into output.
        
        Args:
            from_zSet_fun: function converting the output Z-set into plain output
        Returns:
            tn: the modified topology node"""
        self._from_zSet_fun = from_zSet_fun
        #
        return self
            
    @staticmethod
    def _to_records(unpacked_r_w_tuple_list):
        """Identity: pass (r, w) pairs through unchanged.
        
        Args:
            unpacked_r_w_tuple_list: list of (r, w) tuples
        Returns:
            unpacked_r_w_tuple_list: identity"""
        return unpacked_r_w_tuple_list

    @staticmethod
    def to_records(unpacked_r_w_tuple_list):
        """Expand positive-w entries into an r list.
        
        Args:
            unpacked_r_w_tuple_list: list of (r, w) tuples
        Returns:
            r_list: the record list"""
        r_list = []
        for unpacked_r, w in unpacked_r_w_tuple_list:
            if w > 0:
                for _ in range(w):
                    r_list.append(unpacked_r)
        #
        return r_list

    @staticmethod
    def to_debezium(unpacked_r_w_tuple_list):
        """Turn weighted r into Debezium insert/delete messages.
        
        Args:
            unpacked_r_w_tuple_list: list of (r, w) tuples
        Returns:
            m_list: the Debezium messages"""
        m_list = []
        for m, w in unpacked_r_w_tuple_list:
            if w > 0:
                for _ in range(w):
                    m1 = copy.deepcopy(m)
                    m1["value"]["before"] = None
                    m1["value"]["after"] = m["value"]
                    m1["value"]["op"] = "c"
                    m_list.append(m1)
            elif w < 0:
                for _ in range(-w):
                    m1 = copy.deepcopy(m)
                    m1["value"]["before"] = m["value"]
                    m1["value"]["after"] = None
                    m1["value"]["op"] = "d"
                    m_list.append(m1)
        #
        return m_list

    #

    def process(self, source_str_input_any_list_dict, gc_bool=True):
        """Process source input and return the resulting output.

        If no source has an expiry configuration, all input is pushed together
        in one DBSP step. Otherwise, sources are processed in input dictionary
        order, and each source's split batches are processed before moving to
        the next source.
        
        Args:
            source_str_input_any_list_dict: mapping of source names to input lists
            gc_bool: if True, garbage-collect the state after processing (default = True)
        Return:
            output_any: the latest output"""
        source_tn_dict = self.get_source_nodes()
        has_expiry = any(
            source_tn._source_expiry is not None
            for source_tn in source_tn_dict.values()
        )

        # Preserve the legacy path when source-level expiry is not configured:
        # no sorting, filling, splitting, or sequential source processing.
        if not has_expiry:
            self.push(source_str_input_any_list_dict)
            return self.latest(gc_bool)

        output_any = None
        for source_str, input_records in source_str_input_any_list_dict.items():
            source_tn = source_tn_dict.get(source_str)
            if source_tn is None:
                continue
            if not input_records:
                continue

            if source_tn._source_expiry is None:
                input_zset = source_tn._to_zSet_fun(input_records, source_tn._pack_fun)
                batches = [input_zset]
            else:
                batches = self._prepare_source_batches(source_tn, input_records)

            for batch_zset in batches:
                self._evaluator.push(source_tn._output_nodeId, batch_zset)
                # Keep intermediate source state available to later inputs.
                # Compact only after the whole call finishes.
                step_output = self.latest(gc_bool=False)
                output_any = self._merge_process_outputs(output_any, step_output)

        # Match latest()'s empty output shape if every supplied batch was empty.
        if output_any is None:
            output_any = self.latest(gc_bool)
        elif gc_bool:
            self._evaluator.compact()
        return output_any

    @staticmethod
    def _merge_process_outputs(accumulated, step_output):
        """Concatenate output deltas produced by sequential process steps."""
        if accumulated is None:
            if isinstance(step_output, dict):
                return {key: list(value) for key, value in step_output.items()}
            return list(step_output)
        if isinstance(step_output, dict):
            for key, value in step_output.items():
                accumulated.setdefault(key, []).extend(value)
        else:
            accumulated.extend(step_output)
        return accumulated

    @staticmethod
    def _prepare_source_batches(source_tn, input_records):
        """Sort one source's records, add required fillers, then split by time."""
        expiry = source_tn._source_expiry
        input_zset = source_tn._to_zSet_fun(input_records, source_tn._pack_fun)
        records = [
            (source_tn._unpack_fun(packed_record), weight)
            for packed_record, weight in input_zset.items()
            if weight
        ]
        if not records:
            return []

        # Filling and splitting both depend on event-time order.
        records.sort(key=lambda record_pair: expiry.ts_fun(record_pair[0]))
        previous_max_ts = source_tn.max_seen_ts_int
        positive_records = [record_pair for record_pair in records if record_pair[1] > 0]
        # Only positive weights advance event-time progress.
        first_progress_ts = (
            expiry.ts_fun(positive_records[0][0]) if positive_records else None
        )
        latest_progress_ts = (
            expiry.ts_fun(positive_records[-1][0]) if positive_records else None
        )
        filler_fun = source_tn._filler_fun

        # Fixed-grid, sliding, and session windows need different filler rules.
        if filler_fun is not None and positive_records and expiry.window_kind == "aligned":
            assign_fun = expiry.get_assign_fun(source_tn)
            if previous_max_ts is None:
                start_ts = first_progress_ts
            else:
                previous_ends = assign_fun(previous_max_ts)
                start_ts = (
                    max(previous_ends) if previous_ends
                    else (previous_max_ts // expiry.fill_step_int + 1)
                    * expiry.fill_step_int
                )
            records = _fill_aligned_windows(
                records, start_ts, latest_progress_ts, expiry.ts_fun,
                assign_fun, expiry.fill_step_int, filler_fun,
                coverage_records=positive_records,
            )
        elif filler_fun is not None and expiry.window_kind == "sliding":
            records = _fill_sliding_windows(
                records, expiry.ts_fun, expiry.size_int,
                source_tn._pending_window_ends, previous_max_ts, filler_fun,
            )
        elif filler_fun is not None and expiry.window_kind == "session":
            records = _fill_session_windows(
                records, expiry.ts_fun, expiry.session_gap_int,
                source_tn._pending_window_ends, previous_max_ts, filler_fun,
            )

        # Split after filling so synthetic records follow the same batch limits.
        split_record = positive_records[0][0] if positive_records else records[0][0]
        split_interval = expiry._split_interval(split_record)
        batches = _split_by_time_gap(
            records, expiry.ts_fun, split_interval, previous_max_ts
        )
        if latest_progress_ts is not None:
            source_tn.max_seen_ts_int = (
                latest_progress_ts if previous_max_ts is None
                else max(previous_max_ts, latest_progress_ts)
            )

        batch_zsets = []
        for batch in batches:
            batch_dict = {}
            for record, weight in batch:
                packed_record = source_tn._pack_fun(record)
                batch_dict[packed_record] = batch_dict.get(packed_record, 0) + weight
            batch_zsets.append(ZSet(batch_dict))
        return batch_zsets

    ###
    # Helpers
    ###

    def __foreach(self, foreach_fun):
        """Visit every node from this topology node upstream and apply a side effect.
        
        Args:
            foreach_fun: tn -> None function applied to every node"""
        visited_tn_set = set()
        #
        def ___foreach(tn):
            if tn not in visited_tn_set:
                visited_tn_set.add(tn)
                #
                for mother_tn in tn._mother_tn_set:
                    ___foreach(mother_tn)
                #
                foreach_fun(tn)
        #
        ___foreach(self)

    def __filter(self, filter_fun):
        """Collect nodes matching a predicate from this topology node upstream.
        
        Args:
            filter_fun: tn -> bool - filter predicate
        Returns:
            tn_set: the set of filtered topology nodes"""
        tn_set = set()
        visited_tn_set = set()
        #
        def __filter(tn):
            if tn in visited_tn_set:
                return
            visited_tn_set.add(tn)
            #
            if filter_fun(tn):
                tn_set.add(tn)
            #
            for mother_tn in tn._mother_tn_set:
                __filter(mother_tn)
        #
        __filter(self)
        #
        return tn_set

    ###
    # Getters
    ###

    def get_id(self):
        """Get this node's unique ID.

        Returns:
            id_str: the ID of this topology node"""
        return self._id_str
    
    def get_name(self):
        """Get this node's name.
        
        Returns:
            name_str: the name of this topology node"""
        return self._name_str

    def get_mothers(self):
        """Get this node's direct upstream nodes.
        
        Returns:
            mother_tn_set: the mothers of this topology node"""
        return self._mother_tn_set

    #

    def get_node_by_id(self, id_str):
        """Find a node in the graph from this topology node upstream by id.
        
        Args:
            id_str: node id to search for
        Returns:
            tn: the found topology node or None"""
        tn_set = self.__filter(lambda tn: tn._id_str == id_str)
        #
        if len(tn_set) == 0:
            return None
        else:
            return list(tn_set)[0]
    
    def get_node_by_name(self, name_str):
        """Find a node in the graph from this topology node upstream by name.
        
        Args:
            name_str: name to search for
        Returns:
            tn: the found topology node or None"""
        tn_set = self.__filter(lambda tn: tn._name_str == name_str)
        #
        if len(tn_set) == 0:
            return None
        else:
            return list(tn_set)[0]

    def get_source_nodes(self):
        """Get all source nodes from this topology node upstream, keyed by source name.
        
        Returns:
            name_str_tn_dict: a dictionary mapping the names of the sources to the corresponding topology nodes"""
        tn_set = self.__filter(lambda tn: tn._source_str is not None)
        #
        name_str_tn_dict = {tn._source_str: tn for tn in tn_set}
        #
        return name_str_tn_dict

    def get_sink_nodes(self):
        """Get all sink nodes from this topology node upstream, keyed by sink name.
        
        Returns:
            name_str_tn_dict: a dictionary mapping the names of the sinks to the corresponding topology nodes"""
        tn_set = self.__filter(lambda tn: tn._sink_str is not None)
        #
        name_str_tn_dict = {tn._sink_str: tn for tn in tn_set}
        #
        return name_str_tn_dict

    ###
    # State
    ###

    def get_state(self):
        """The underlying evaluator (circuit state).
        
        Return:
            evaluator: the evaluator of this topology node"""
        return self._evaluator

    def get_source_process_state(self):
        """Return event-time progress held outside the DBSP evaluator."""
        return {
            source_str: {
                "max_seen_ts_int": source_tn.max_seen_ts_int,
                "pending_window_ends": set(source_tn._pending_window_ends),
            }
            for source_str, source_tn in self.get_source_nodes().items()
        }

    def set_source_process_state(self, source_process_state_dict):
        """Restore source event-time progress, tolerating old checkpoints."""
        source_tn_dict = self.get_source_nodes()
        for source_str, process_state in source_process_state_dict.items():
            source_tn = source_tn_dict.get(source_str)
            if source_tn is None:
                continue
            source_tn.max_seen_ts_int = process_state.get("max_seen_ts_int")
            source_tn._pending_window_ends = set(
                process_state.get("pending_window_ends", ())
            )

    def set_state(self, evaluator):
        """Replace the underlying evaluator (circuit state).
        
        Args:
            evaluator: pydbsp Evaluator running the circuit"""
        self._evaluator = evaluator

    #

    def load_state(self, serialized_state_bytes):
        """Restore state from bytes produced by save_state.
        
        Args:
            serialized_state_bytes: bytes previously produced by save_state"""
        evaluator = cloudpickle.loads(serialized_state_bytes)
        #
        self.set_state(evaluator)

    def save_state(self):
        """Serialize the current state to bytes.
        
        Returns:
            serialized_state_bytes: the current state of this topology node in bytes"""
        serialized_state_bytes = cloudpickle.dumps(self.get_state())
        #
        return serialized_state_bytes

    #

    def get_state_size(self):
        """Size of the serialized state in bytes.
        
        Returns:
            state_size_int: the size in bytes of the serialized state"""
        state_size_int = len(cloudpickle.dumps(self.get_state()))
        #
        return state_size_int

    #

    def topology(self, include_ids=False):
        """Render the graph from this topology node upstream as a nested expression string.
        
        Args:
            include_ids: if True, include node ids in the rendered graph
        Returns:
            str: the graph from this topology node upstream as a nested expression string"""
        def _topology(tn, visited_tn_set):
            if tn in visited_tn_set:
                if include_ids:
                    return f"REF:{tn._name_str}_{tn._id_str}"
                else:
                    return f"REF:{tn._name_str}"
            #       
            visited_tn_set.add(tn)
            #        
            include_ids_bool = include_ids
            mothers_int = len(tn._mother_tn_set)
            #
            mothers_list = list(tn._mother_tn_set)
            #
            match mothers_int:
                case 0:
                    if include_ids_bool:
                        return f"{tn._name_str}_{tn._id_str}"
                    else:
                        return tn._name_str
                case 1:
                    mother_str = _topology(mothers_list[0], visited_tn_set)
                    if include_ids_bool:
                        return f"{tn._name_str}_{tn._id_str}({mother_str})"
                    else:
                        return f"{tn._name_str}({mother_str})"
                case 2:
                    mother1_str = _topology(mothers_list[0], visited_tn_set)
                    mother2_str = _topology(mothers_list[1], visited_tn_set)
                    if include_ids_bool:
                        return f"{tn._name_str}_{tn._id_str}({mother1_str}, {mother2_str})"
                    else:
                        return f"{tn._name_str}({mother1_str}, {mother2_str})"
        #
        return _topology(self, set())

    def mermaid(self, include_ids=False):
        """Render the graph from this topology node upstream as a Mermaid diagram.
        
        Args:
            include_ids: if True, include node ids in the rendered graph
        Returns:
            str: the graph upstream from this topology node as a Mermaid diagram"""
        include_ids_bool = include_ids
        mermaid_edge_str_set = set()
        visited_tn_set = set()
        #
        def collect_edges(tn):
            if tn in visited_tn_set:
                return
            visited_tn_set.add(tn)
            #
            for mother_tn in tn._mother_tn_set:
                if include_ids_bool:
                    mermaid_edge_str = f"{mother_tn._id_str}[{mother_tn._name_str}_{tn._id_str}] --> {tn._id_str}[{tn._name_str}_{tn._id_str}]\n"
                else:
                    mermaid_edge_str = f"{mother_tn._id_str}[{mother_tn._name_str}] --> {tn._id_str}[{tn._name_str}]\n"
                #
                mermaid_edge_str_set.add(mermaid_edge_str)
                #
                collect_edges(mother_tn)
        #
        collect_edges(self)
        #
        mermaid_top_str = "```mermaid\ngraph TD\n"
        mermaid_edges_str = "".join(mermaid_edge_str_set)
        mermaid_bottom_str = "```"
        #
        return mermaid_top_str + mermaid_edges_str + mermaid_bottom_str
