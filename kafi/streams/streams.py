import copy
import logging
import sys
import threading
import uuid

import cloudpickle

from kafi.helpers import get_millis, compress, decompress
from kafi.streams.topologynode import TopologyNode

ALL_MESSAGES = -1

#

logger = logging.getLogger(__name__)

#

default_checkpoint_interval_float = 1.0

#

streams_prefix_str = "streams_thread_"
checkpoint_suffix_str = "_checkpoint"

def create_name():
    """Generate a unique thread name for this Streams instance.
    
    Returns:
        str: the unique thread name"""
    return f"{streams_prefix_str}{str(uuid.uuid4())}"

#

class Streams(TopologyNode):

    #
    # Sources and sinks
    #

    @staticmethod
    def source(storage, source_str, topic_str=None, expiry=None, filler_fun=None,
               **kwargs):
        """Create a source node backed by a storage topic.

        Args:
            storage: storage backend implementing consumer() (e.g. Kafka)
            source_str: name of the input source
            topic_str: topic name on storage; defaults to source_str
            expiry: optional source expiry/window configuration
            filler_fun: optional ``ts -> source_record`` function for windows
            **kwargs: passed to storage.consumer() at runtime
        Returns:
            tn: the newly created source topology node"""
        if "priority_int" in kwargs:
            raise TypeError("priority_int is no longer supported")
        tn = TopologyNode.source(source_str, expiry=expiry, filler_fun=filler_fun)
        tn.__class__ = Streams
        #
        source_tn = tn.get_source_nodes()[source_str]
        source_tn._topic_dict = {"storage": storage,
                                 "topic": source_str if topic_str is None else topic_str,
                                 "kwargs": kwargs}
        #
        return tn

    def source_order(self, source_str_list):
        """Set the Kafka poll order for a built Streams topology.

        List every source exactly once. Results are passed to ``process`` in
        this order, but an empty poll does not delay other sources.
        """
        if self._reset_fun is None:
            raise RuntimeError("source_order must be set on a built Streams topology")
        if isinstance(source_str_list, str):
            raise TypeError("source_order must be a sequence of source names")
        source_str_list = list(source_str_list)
        if not all(isinstance(source_str, str) for source_str in source_str_list):
            raise TypeError("source_order entries must be strings")
        ordered_sources = set(source_str_list)
        if len(source_str_list) != len(ordered_sources):
            raise ValueError("source_order cannot contain duplicate sources")

        source_names = set(self.get_source_str_topic_dict_dict())
        if ordered_sources != source_names:
            missing_sources = source_names - ordered_sources
            unknown_sources = ordered_sources - source_names
            raise ValueError(
                "source_order must list every Streams source exactly once; "
                f"missing={sorted(missing_sources)}, unknown={sorted(unknown_sources)}"
            )

        self._source_order_str_list = source_str_list
        return self
    
    def sink(self, storage, sink_str, topic_str=None, **kwargs):
        """Mark a topology node as a sink backed by a topic.

        Args:
            storage: storage backend implementing producer() (e.g. Kafka)
            sink_str: name of the output sink
            topic_str: topic name on storage; defaults to sink_str
            **kwargs: passed to storage.producer() at runtime
        Returns:
            tn: the marked topology node"""
        tn = super().sink(sink_str)
        #
        tn._topic_dict = {"storage": storage,
                          "topic": sink_str if topic_str is None else topic_str,
                          "kwargs": kwargs}
        tn._fun_dict = None
        #
        return tn

    def sink_fun(self, foreach_fun, sink_str, finally_fun=lambda: None):
        """Mark a topology node as a sink backed by a function (plus a clean-up function).

        Args:
            foreach_fun: function to call on each record landing in the sink
            sink_str: name of the output sink
            finally_fun: function to clean up resources used in the foreach_fun (default: lambda: None)
        Returns:
            tn: the marked topology node"""
        tn = super().sink(sink_str)
        #
        tn._fun_dict = {"foreach": foreach_fun,
                        "finally": finally_fun}
        tn._topic_dict = None
        #
        return tn

    #
    # Streams main methods
    #

    @staticmethod
    def start_streams(built_tn, checkpoint_storage=None, checkpoint_topic_str=None, checkpoint_interval_float=default_checkpoint_interval_float, **kwargs):
        """Run streams() in a background thread; returns a function to stop it.

        Args:
            built_tn: built tn to run
            checkpoint_storage: storage backend for checkpoints, or None to disable checkpointing
            checkpoint_topic_str: topic name used to store checkpoints
            checkpoint_interval_float: seconds between checkpoints
            **kwargs: passed through to streams()
        Returns:
            stop_fun: None -> None function to stop the Streams processing thread"""
        def _run_fun(stop_event):
            logger.info("Starting Streams...")
            #
            Streams.streams(built_tn, checkpoint_storage=checkpoint_storage, checkpoint_topic_str=checkpoint_topic_str, checkpoint_interval_float=checkpoint_interval_float, stop_event=stop_event, **kwargs)
        #
        def _stop_fun():
            stop_event.set()
            logger.info("Safely stopping Streams...")
            thread.join()
            logger.info("...done.")
        #
        stop_event = threading.Event()
        thread = threading.Thread(target=_run_fun, args=[stop_event])
        thread.daemon = True
        thread.name = create_name()
        thread.start()
        #
        return _stop_fun

    #

    @staticmethod 
    def streams(built_tn, checkpoint_storage=None, checkpoint_topic_str=None, checkpoint_interval_float=default_checkpoint_interval_float, stop_event=None, **kwargs):
        """Build consumers/producers or functions from the topology's sources/sinks and run streams_fun().

        Args:
            built_tn: built tn to run
            checkpoint_storage: storage backend for checkpoints, or None to disable checkpointing
            checkpoint_topic_str: topic name used to store checkpoints
            checkpoint_interval_float: seconds between checkpoints
            stop_event: threading.Event that stops the loop once set
            **kwargs: passed through to storage.producer()/consumer()"""
        source_str_topic_dict_dict = built_tn.get_source_str_topic_dict_dict()
        if len(source_str_topic_dict_dict) == 0:
            raise Exception("No source.")
        #
        sink_str_topic_dict_dict = built_tn.get_sink_str_topic_dict_dict()
        sink_str_fun_dict_dict = built_tn.get_sink_str_fun_dict_dict()
        if len(sink_str_topic_dict_dict) + len(sink_str_fun_dict_dict) == 0:
            raise Exception("No sink.")
        #
        if not built_tn._sink_str_list:
            raise Exception("Sink is not terminal.")
        #
        sink_str_producer_dict = {}
        for sink_str, topic_dict in sink_str_topic_dict_dict.items():
            storage = topic_dict["storage"]
            topic_str = topic_dict["topic"]
            sink_kwargs = topic_dict["kwargs"]
            #
            producer = storage.producer(topic_str, **sink_kwargs)
            #
            sink_str_producer_dict[sink_str] = producer
        #
        def get_producer_foreach_fun(sink_str):
            producer = sink_str_producer_dict[sink_str]
            #
            return producer.produce_list
        #
        def get_producer_finally_fun(sink_str):
            producer = sink_str_producer_dict[sink_str]
            return producer.close
        #
        sink_str_foreach_fun_finally_fun_tuple_dict = {}
        for sink_str, _ in sink_str_topic_dict_dict.items():
            sink_str_foreach_fun_finally_fun_tuple_dict[sink_str] = (get_producer_foreach_fun(sink_str), get_producer_finally_fun(sink_str))
        #
        for sink_str, fun_dict in sink_str_fun_dict_dict.items():
            sink_str_foreach_fun_finally_fun_tuple_dict[sink_str] = (fun_dict["foreach"], fun_dict["finally"])
        #
        Streams.streams_fun(built_tn, sink_str_foreach_fun_finally_fun_tuple_dict, checkpoint_storage=checkpoint_storage, checkpoint_topic_str=checkpoint_topic_str, checkpoint_interval_float=checkpoint_interval_float, stop_event=stop_event, **kwargs)

    #

    @staticmethod
    def streams_fun(built_tn, sink_str_foreach_fun_finally_fun_tuple_dict, checkpoint_storage=None, checkpoint_topic_str=None, checkpoint_interval_float=default_checkpoint_interval_float, stop_event=None, **kwargs):
        """Main streams loop: consume, push through the topology, produce, checkpoint, repeat.

        Args:
            built_tn: built tn to run
            sink_str_foreach_fun_finally_fun_tuple_dict: dict, sink_str -> (produce_fun, close_fun)
            checkpoint_storage: storage backend for checkpoints, or None to disable checkpointing
            checkpoint_topic_str: topic name used to store checkpoints
            checkpoint_interval_float: seconds between checkpoints
            stop_event: threading.Event that stops the loop once set
            **kwargs: extra options, e.g. group, step_fun, progress, chunk_size_bytes"""
        checkpoint_topic_str = checkpoint_topic_str
        checkpoint_interval_float = checkpoint_interval_float
        #
        outputs_int = 0
        #
        def progress_fun(built_tn, source_str_offsets_dict_dict, time_int):
            if kwargs.get("state", False):
                sys.stdout.write(f"\rUptime: {(time_int - initial_time_int) / 1000:.3f}s, State size: {built_tn.get_state_size() / 1024:.2f} KB, Source offsets: {source_str_offsets_dict_dict}, Sink outputs: {outputs_int} ")
            else:
                sys.stdout.write(f"\rUptime: {(time_int - initial_time_int) / 1000:.3f}s, Source offsets: {source_str_offsets_dict_dict}, Sink outputs: {outputs_int} ")
            #
            sys.stdout.flush()
        #
        step_fun = kwargs["step_fun"] if "step_fun" in kwargs else lambda _1, _2: None
        #
        initial_time_int = get_millis()
        #
        def save_checkpoint(source_str_offsets_dict_dict, last_checkpointed_source_str_offsets_dict_dict):
            if source_str_offsets_dict_dict == last_checkpointed_source_str_offsets_dict_dict:
                logger.info("Skipping checkpoint save (state unchanged).")
                return last_checkpointed_source_str_offsets_dict_dict
            #
            checkpoint_dict = {"state": built_tn.get_state(),
                               "offsets": source_str_offsets_dict_dict,
                               "source_process_state": built_tn.get_source_process_state()}
            checkpoint_dict_bytes = cloudpickle.dumps(checkpoint_dict)
            compressed_checkpoint_dict_bytes = compress(checkpoint_dict_bytes)
            #
            logger.info("Saving checkpoint...")
            chunk_size_bytes_int = kwargs["chunk_size_bytes"] if "chunk_size_bytes" in kwargs else 1000
            producer = checkpoint_storage.producer(checkpoint_topic_str, type="bytes", chunk_size_bytes=chunk_size_bytes_int, **kwargs)
            producer.produce(compressed_checkpoint_dict_bytes, key=built_tn.get_id())
            producer.close()
            logger.info("...saving checkpoint done (%d KB compressed, %d KB uncompressed).", len(compressed_checkpoint_dict_bytes) / 1024, len(checkpoint_dict_bytes) / 1024)
            #
            return copy.deepcopy(source_str_offsets_dict_dict)
        #
        def load_checkpoint(built_tn):
            checkpoint_group_str = group_str + checkpoint_suffix_str
            checkpoint_kwargs = kwargs.copy()
            checkpoint_kwargs["group"] = checkpoint_group_str
            #
            logger.debug("Checkpoint consumer group ('%s') offsets for topic '%s': %s", checkpoint_group_str, checkpoint_topic_str, checkpoint_storage.group_offsets(checkpoint_group_str).get(checkpoint_group_str, {}).get(checkpoint_topic_str, {}))
            #
            m_list = checkpoint_storage.compact(checkpoint_topic_str, value_type="bytes", dechunk=True, **checkpoint_kwargs)
            #
            source_str_offsets_dict_dict = None
            if len(m_list) > 0:
                checkpoint_m = m_list[-1]
                compressed_checkpoint_dict_bytes = checkpoint_m["value"]
                #
                logger.info("Loading checkpoint...")
                checkpoint_dict_bytes = decompress(compressed_checkpoint_dict_bytes)
                checkpoint_dict = cloudpickle.loads(checkpoint_dict_bytes)
                built_tn.set_state(checkpoint_dict["state"])
                built_tn.set_source_process_state(
                    checkpoint_dict.get("source_process_state", {})
                )
                source_str_offsets_dict_dict = checkpoint_dict["offsets"]
                #
                checkpoint_offsets = {checkpoint_topic_str: {checkpoint_m["partition"]: checkpoint_m["offset"] + 1}}
                checkpoint_consumer = checkpoint_storage.consumer(checkpoint_topic_str, **checkpoint_kwargs)
                checkpoint_consumer.commit(checkpoint_offsets)
                checkpoint_consumer.close()
                #
                logger.info("...loading checkpoint done (%d KB compressed, %d KB uncompressed).", len(compressed_checkpoint_dict_bytes) / 1024, len(checkpoint_dict_bytes) / 1024)
            #
            return source_str_offsets_dict_dict
        #
        group_str = kwargs["group"] if "group" in kwargs else f"streams_{get_millis()}"
        #
        source_str_topic_dict_dict = built_tn.get_source_str_topic_dict_dict()
        source_str_list = getattr(built_tn, "_source_order_str_list", None)
        if source_str_list is None:
            source_str_list = list(source_str_topic_dict_dict)
        # Preserve this order in the dictionary passed to TopologyNode.process().
        #
        source_str_offsets_dict_dict = None
        if checkpoint_storage is not None and checkpoint_topic_str:
            checkpoint_time_int = get_millis()
            #
            checkpoint_storage.enable_auto_commit(False)
            checkpoint_storage.commit_after_processing(False)
            #
            if checkpoint_storage.exists(checkpoint_topic_str):
                if checkpoint_storage.partitions(checkpoint_topic_str)[checkpoint_topic_str] > 1:
                    raise Exception("The checkpoint topic must have only one partition.")
                #
                source_str_offsets_dict_dict = load_checkpoint(built_tn)
            else:
                checkpoint_storage.create(checkpoint_topic_str)
        #
        source_str_consumer_dict = {}
        for source_str in source_str_list:
            topic_dict = source_str_topic_dict_dict[source_str]
            storage = topic_dict["storage"]
            topic_str = topic_dict["topic"]
            source_kwargs = copy.deepcopy(topic_dict["kwargs"])
            #
            source_kwargs["group"] = group_str
            #
            logger.debug("Source consumer group ('%s') offsets for topic '%s': %s", group_str, topic_str, storage.group_offsets(group_str).get(group_str, {}).get(topic_str, {}))
            #
            if checkpoint_storage is not None and source_kwargs.get("enable_auto_commit", storage.enable_auto_commit()):
                logger.warning("Checkpointing enabled but enable_auto_commit is True for source '%s': checkpoint/offset consistency guarantee does not hold.", source_str)
            #
            if source_str_offsets_dict_dict is not None:
                if source_str in source_str_offsets_dict_dict:
                    source_kwargs["offsets"] = source_str_offsets_dict_dict[source_str]
                    #
                    logger.debug("Source consumer group offsets for topic '%s' overridden by checkpoint offsets: %s", source_str, source_str_offsets_dict_dict[source_str])
            #
            consumer = storage.consumer(topic_str, **source_kwargs)
            #
            source_str_consumer_dict[source_str] = consumer
        #
        source_str_partitions_int_dict = {}
        for source_str in source_str_list:
            topic_dict = source_str_topic_dict_dict[source_str]
            storage = topic_dict["storage"]
            topic_str = topic_dict["topic"]
            #
            partitions_int = storage.partitions(topic_str)[topic_str]
            #
            source_str_partitions_int_dict[source_str] = partitions_int
        #
        source_str_m_list_dict = {}
        #
        last_checkpointed_source_str_offsets_dict_dict = (
            copy.deepcopy(source_str_offsets_dict_dict) if source_str_offsets_dict_dict else {}
        )
        source_str_offsets_dict_dict = {}
        last_committed_source_str_offsets_dict_dict = {}
        #
        try:
            while (stop_event is None or not stop_event.is_set()):
                for source_str in source_str_list:
                    consumer = source_str_consumer_dict[source_str]
                    m_list = consumer.consume()
                    #
                    source_str_m_list_dict[source_str] = m_list
                #
                for source_str in source_str_list:
                    source_m_list = source_str_m_list_dict[source_str]
                    source_partitions_int = source_str_partitions_int_dict[source_str]
                    for partition_int in range(source_partitions_int):
                        offset_int = next(
                            (m["offset"] for m in reversed(source_m_list)
                             if m["partition"] == partition_int),
                            None,
                        )
                        if offset_int is not None:
                            source_str_offsets_dict_dict.setdefault(source_str, {})[partition_int] = offset_int + 1
                #
                sink_str_sink_m_list_dict = built_tn.process(source_str_m_list_dict)
                #
                step_fun(built_tn, source_str_offsets_dict_dict)
                #
                for sink_str, (foreach_fun, _) in sink_str_foreach_fun_finally_fun_tuple_dict.items():
                    sink_m_list = sink_str_sink_m_list_dict.get(sink_str, [])
                    if sink_m_list != []:
                        foreach_fun(sink_m_list)
                        #
                        outputs_int += len(sink_m_list)
                #
                time_int = get_millis()
                #
                if kwargs.get("progress", False):
                    progress_fun(built_tn, source_str_offsets_dict_dict, time_int)
                #
                if checkpoint_storage is not None and (time_int - checkpoint_time_int) > checkpoint_interval_float * 1000:
                    last_checkpointed_source_str_offsets_dict_dict = save_checkpoint(source_str_offsets_dict_dict, last_checkpointed_source_str_offsets_dict_dict)
                    #
                    checkpoint_time_int = get_millis()
                #
                if source_str_offsets_dict_dict and source_str_offsets_dict_dict != last_committed_source_str_offsets_dict_dict:
                    for source_str, offsets_dict in source_str_offsets_dict_dict.items():
                        if offsets_dict:
                            consumer = source_str_consumer_dict[source_str]
                            #
                            consumer.commit(offsets_dict)
                            #
                            logger.info("Committed %s for source %s.", offsets_dict, source_str)
                    #
                    last_committed_source_str_offsets_dict_dict = copy.deepcopy(source_str_offsets_dict_dict)
                #
        except Exception:
            logger.exception("Exception in streams loop")
            raise
        finally:
            for sink_str, (_, finally_fun) in sink_str_foreach_fun_finally_fun_tuple_dict.items():
                try:
                    finally_fun()
                except Exception:
                    logger.exception("Exception in finally_fun() for sink '%s'", sink_str)
            #
            for consumer in source_str_consumer_dict.values():
                try:
                    consumer.close()
                except Exception:
                    logger.exception("Exception in clean up.")
    ###
    # Sources/sinks helpers
    ###

    def get_source_str_topic_dict_dict(self):
        """Topic config per source, keyed by source name.
        
        Returns:
            source_str_topic_dict_dict: a dictionary mapping source names to their corresponding topic dictionaries"""
        return {source_str: source_tn._topic_dict for source_str, source_tn in self.get_source_nodes().items()}
    
    def get_sink_str_topic_dict_dict(self):
        """Topic config per sink, keyed by sink name.
        
        Returns:
            sink_str_topic_dict_dict: a dictionary mapping sink names to their corresponding topic dictionaries"""
        return {sink_str: sink_tn._topic_dict for sink_str, sink_tn in self.get_sink_nodes().items() if sink_tn._topic_dict is not None}

    def get_sink_str_fun_dict_dict(self):
        """Function config per sink, keyed by sink name.
        
        Returns:
            sink_str_fun_dict_dict: a dictionary mapping sink names to their corresponding function dictionaries"""
        return {sink_str: sink_tn._fun_dict for sink_str, sink_tn in self.get_sink_nodes().items() if sink_tn._fun_dict is not None}

    ###
    # Thread helpers
    ###

    @staticmethod
    def threads():
        """All currently running Streams background threads.
        
        Returns:
            streams_thread_list: the list of currently running Streams threads"""
        thread_list = threading.enumerate()
        #
        streams_thread_list = [thread for thread in thread_list if thread.name.startswith(streams_prefix_str)]
        #
        return streams_thread_list
    
    ###
    # Cloudpickle
    ###

    def __getstate__(self):
        """Cloudpickle hook: drop unpicklable state (storage, step_fun) before serializing.
        
        Returns:
            state: the picklable state"""
        state = self.__dict__.copy()
        #
        state.pop("step_fun", None)
        #
        if "_fun_dict" in state and state["_fun_dict"]:
            topic_dict = state["_fun_dict"].copy()
            topic_dict.pop("foreach", None)
            topic_dict.pop("finally", None)
            state["_fun_dict"] = topic_dict
        #
        if "_topic_dict" in state and state["_topic_dict"]:
            topic_dict = state["_topic_dict"].copy()
            topic_dict.pop("storage", None)
            state["_topic_dict"] = topic_dict
        #
        return state
