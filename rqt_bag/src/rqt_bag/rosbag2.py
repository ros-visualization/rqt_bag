# Copyright (c) 2019, PickNik Consulting.
# Copyright (c) 2020, Open Source Robotics Foundation, Inc.
#
# Redistribution and use in source and binary forms, with or without
# modification, are permitted provided that the following conditions are met:
#
#    * Redistributions of source code must retain the above copyright
#      notice, this list of conditions and the following disclaimer.
#
#    * Redistributions in binary form must reproduce the above copyright
#      notice, this list of conditions and the following disclaimer in the
#      documentation and/or other materials provided with the distribution.
#
#    * Neither the name of the Willow Garage nor the names of its
#      contributors may be used to endorse or promote products derived from
#      this software without specific prior written permission.
#
# THIS SOFTWARE IS PROVIDED BY THE COPYRIGHT HOLDERS AND CONTRIBUTORS "AS IS"
# AND ANY EXPRESS OR IMPLIED WARRANTIES, INCLUDING, BUT NOT LIMITED TO, THE
# IMPLIED WARRANTIES OF MERCHANTABILITY AND FITNESS FOR A PARTICULAR PURPOSE
# ARE DISCLAIMED. IN NO EVENT SHALL THE COPYRIGHT HOLDER OR CONTRIBUTORS BE
# LIABLE FOR ANY DIRECT, INDIRECT, INCIDENTAL, SPECIAL, EXEMPLARY, OR
# CONSEQUENTIAL DAMAGES (INCLUDING, BUT NOT LIMITED TO, PROCUREMENT OF
# SUBSTITUTE GOODS OR SERVICES; LOSS OF USE, DATA, OR PROFITS; OR BUSINESS
# INTERRUPTION) HOWEVER CAUSED AND ON ANY THEORY OF LIABILITY, WHETHER IN
# CONTRACT, STRICT LIABILITY, OR TORT (INCLUDING NEGLIGENCE OR OTHERWISE)
# ARISING IN ANY WAY OUT OF THE USE OF THIS SOFTWARE, EVEN IF ADVISED OF THE
# POSSIBILITY OF SUCH DAMAGE.

"""A rosbag abstraction with functionality required by rqt_bag."""

from collections import namedtuple
import os
from pathlib import Path
import threading
import time
from typing import Callable, Iterable, Iterator, List, Optional, Sequence, Union

from qt_gui.plugin_descriptor import PluginDescriptor

from rclpy import logging
from rclpy.clock import Clock, ClockType
from rclpy.duration import Duration
from rclpy.serialization import deserialize_message
from rclpy.time import Time

import rosbag2_py
from rosbag2_py import get_default_storage_id, StorageFilter

from rosidl_runtime_py.utilities import get_message

from rqt_bag import bag_helper
from rqt_bag.bag_index import BagIndex, BagIndexPlugin, BagNotSupported, BagReader
from rqt_gui.rospkg_plugin_provider import RospkgPluginProvider

WRITE_ONLY_MSG = 'open for writing only, returning None'

Entry = namedtuple('Entry', ['topic', 'data', 'timestamp'])


class MessageTypeUnavailableError(Exception):
    """The message type of a bag entry is not available in the current environment."""


_index_plugin_classes: Sequence[type[BagIndex]] | None = None

# Set to nonempty value to read every bag through its storage plugin, as if no
# message index existed. Bags are read correctly either way, so this is only
# there to work around a backend that misbehaves on a particular bag.
DISABLE_INDEX_ENVIRONMENT_VARIABLE = 'RQT_BAG_DISABLE_MESSAGE_INDEX'


def get_index_plugin_classes(
        cache_settings=None,
        reload: bool = False) -> Sequence[type[BagIndex]]:
    """
    Discover the bag index backends that are installed.

    The result is cached in the module, because discovering the plugins means
    loading every one of them.

    :param cache_settings: the plugin discovery cache of the rqt plugin context,
        or None to always discover from scratch
    :param reload: run the discovery again, even if it ran before
    :returns: the index backends bags can be indexed with, in discovery order, or
        an empty list when DISABLE_INDEX_ENVIRONMENT_VARIABLE is set
    """
    global _index_plugin_classes

    disable_var_value = os.environ.get(DISABLE_INDEX_ENVIRONMENT_VARIABLE)
    if disable_var_value not in (None, '', '0', 'False', 'false'):
        logging.get_logger('rqt_bag.Rosbag2').debug(
            f'index usage disabled by {DISABLE_INDEX_ENVIRONMENT_VARIABLE}={disable_var_value}')
        return []

    if _index_plugin_classes is None or reload:
        provider = RospkgPluginProvider('rqt_bag', 'rqt_bag::BagIndexPlugin')
        index_plugin_classes: list[type[BagIndex]] = []
        for descriptor in provider.discover(cache_settings):
            descriptor: PluginDescriptor
            try:
                plugin: BagIndexPlugin = provider.load(descriptor.plugin_id(), plugin_context=None)
                index_plugin_classes.append(plugin.get_plugin_class())
                provider.unload(plugin)
            except Exception as e:
                logging.get_logger('rqt_bag.Rosbag2').error(
                    f'Error loading bag index plugin {descriptor.plugin_id()}: {e}')
        _index_plugin_classes = index_plugin_classes

    return list(_index_plugin_classes)


class Rosbag2:

    def __init__(self, bag_path: str, recording=False, topics={},
                 serialization_format='cdr', storage_id=get_default_storage_id(),
                 index_plugin_cache_settings=None, index_plugin_classes=None,
                 index_progress_cb: Callable[[int], None] | None = None):
        self.bag_path: str = bag_path
        self.reader: BagReader | None = None
        self._logger = logging.get_logger('rqt_bag.Rosbag2')
        self._index: BagIndex | None = None
        self._index_built: bool = False
        self._index_lock = threading.Lock()
        self._index_plugin_classes: Sequence[type[BagIndex]] = []
        self._index_build_progress_cb = index_progress_cb

        if recording:
            self.metadata = rosbag2_py.BagMetadata()
            self.metadata.starting_time = Clock(clock_type=ClockType.SYSTEM_TIME).now()
            self.metadata.duration = Duration(nanoseconds=0)
            self.topic_metadata_map = topics
        else:
            # Bags recorded with per-message compression store the compressed payload in
            # the storage file. A plain SequentialReader returns those payloads verbatim,
            # which breaks message deserialization, so open those bags with a
            # SequentialCompressionReader, which decompresses messages transparently.
            # The compression settings are read from the metadata before opening the bag,
            # because opening a compressed bag with a plain reader may already fail.
            metadata_io = rosbag2_py.MetadataIo()
            metadata = (metadata_io.read_metadata(bag_path)
                        if metadata_io.metadata_file_exists(bag_path) else None)
            message_compressed = (metadata is not None and bool(metadata.compression_format)
                                  and metadata.compression_mode.upper() == 'MESSAGE')
            self.reader = (rosbag2_py.SequentialCompressionReader() if message_compressed
                           else rosbag2_py.SequentialReader())
            self.reader.open(
                rosbag2_py.StorageOptions(uri=bag_path), rosbag2_py.ConverterOptions())
            self.metadata = self.reader.get_metadata()
            self.db_name = os.path.join(self.bag_path, self.metadata.relative_file_paths[0])
            self.topic_metadata_map = {
                t_info.topic_metadata.name: t_info.topic_metadata
                for t_info in self.metadata.topics_with_message_count
            }
            self.read_order = rosbag2_py.ReadOrder(
                sort_by=rosbag2_py.ReadOrderSortBy.ReceivedTimestamp,
                reverse=False)
            self._index_plugin_classes = list(
                get_index_plugin_classes(index_plugin_cache_settings)
                if index_plugin_classes is None else index_plugin_classes)

            # Build the index. Errors are logged and leave the bag without an index.
            self._get_index()

    def __del__(self):
        with self._index_lock:
            if self._index is not None:
                self._index.close()
                self._index = None
                self._index_built = False

    def _get_index(self):
        """
        Get the message index of this bag, or None if no index plugin supports this storage.

        The index is built when the bag is opened, and kept open for the lifetime
        of this bag. Every failure to build it is logged and reported as None, so
        that callers can fall back to the storage plugin reader.
        """
        if self._index_built:
            return self._index

        with self._index_lock:
            if self._index_built:
                return self._index
            self._index_built = True

            bag_path = Path(self.bag_path)
            declined: list[str] = []
            for index_class in self._index_plugin_classes:
                if not index_class.is_bag_supported(bag_path, self.metadata):
                    declined.append(f'{index_class.__name__}: unsupported storage '
                                    f'{self.metadata.storage_identifier!r}')
                    continue
                try:
                    self._logger.info(
                        f'Trying to load {index_class.__name__} index of {self.bag_path}')
                    start = time.perf_counter()
                    self._index = index_class(
                        bag_path, self.metadata, self.reader, self._index_build_progress_cb)
                    duration = time.perf_counter() - start
                    stats = self._index.stats()
                    self._logger.info(
                        f'Loaded message index of {stats.num_topics} topics and '
                        f'{stats.num_messages} messages in {duration:.3f} s')
                    return self._index
                except BagNotSupported as e:
                    self._logger.debug(
                        f'{index_class.__name__} does not index {self.bag_path}: {e}')
                    declined.append(f'{index_class.__name__}: {e}')
                    self._index = None
                except Exception as e:
                    self._logger.warning(
                        f'Not using the {index_class.__name__} index of {self.bag_path}: {e}')
                    declined.append(f'{index_class.__name__}: {e}')
                    self._index = None

            if self._index is None and self._index_plugin_classes:
                # Every backend either declined this bag or choked on it.  Reading the
                # bag still works, only slower, but the reason is worth a warning: it
                # can be something the user can fix, like a missing ZSTD codec.
                self._logger.warning(
                    f'No message index for {self.bag_path}, its messages will be read '
                    f'without an index: {"; ".join(declined)}')
            return self._index

    def size(self):
        """Get the size of the rosbag."""
        return self.metadata.bag_size

    def _has_no_messages(self):
        # The starting time of a recorded bag without messages is not a valid timestamp.
        # A bag being recorded starts when the recording does, also before its first message.
        return self.reader is not None and self.metadata.message_count == 0

    def get_earliest_timestamp(self):
        """Get the timestamp of the earliest message in the bag, or None if it has none."""
        if self._has_no_messages():
            return None
        return self.metadata.starting_time

    def get_latest_timestamp(self):
        """Get the timestamp of the most recent message in the bag, or None if it has none."""
        if self._has_no_messages():
            return None
        return self.metadata.starting_time + self.metadata.duration

    def set_latest_timestamp(self, t):
        self.metadata.duration = t - self.metadata.starting_time

    def get_topics(self):
        """Get all of the topics used in this bag."""
        return sorted(self.topic_metadata_map.keys())

    def get_topic_type(self, topic):
        """Get the topic type for a given topic name."""
        if topic not in self.topic_metadata_map:
            return None
        return self.topic_metadata_map[topic].type

    def get_topic_metadata(self, topic):
        """Get the full metadata for a given topic name."""
        if topic not in self.topic_metadata_map:
            return None
        return self.topic_metadata_map[topic]

    def get_topics_by_type(self):
        """Return a map of topic data types to a list of topics publishing that type."""
        topics_by_type = {}
        for name, topic in self.topic_metadata_map.items():
            topics_by_type.setdefault(topic.type, []).append(name)
        return topics_by_type

    def get_entry(self, timestamp, topic=None):
        """
        Get the (serialized) entry for a specific timestamp.

        Returns the entry that is closest in time (<=) to the provided timestamp.
        """
        if not self.reader:
            self._logger.warning('get_entry - ' + WRITE_ONLY_MSG)
            return None

        index = self._get_index()
        if index is not None:
            if topic:
                if topic in index:
                    hit = index.entry_at_or_before(topic, timestamp.nanoseconds)
                    if hit is None:
                        return None
                    data, entry_timestamp = hit
                    return Entry(topic, data, entry_timestamp)
                else:
                    # The index knows every message of the bag: a topic it does not
                    # list holds no message here, no need to read the bag to learn that.
                    return None
            else:
                hit = index.any_timestamp_at_or_before(timestamp.nanoseconds)
                if hit is None:
                    return None
                _, topic = hit
                entry = index.entry_at_or_before(topic, timestamp.nanoseconds)
                if entry is None:
                    return None
                data, entry_timestamp = entry
                return Entry(topic, data, entry_timestamp)

        self.reader.set_read_order(rosbag2_py.ReadOrder(reverse=True))
        self.reader.seek(timestamp.nanoseconds)

        # Set filter for topic of string type
        if topic:
            storage_filter = StorageFilter(topics=[topic])
            self.reader.set_filter(storage_filter)

        result = self.read_next() if self.reader.has_next() else None
        # No filter
        self.reader.reset_filter()
        return result

    def get_entry_after(self, timestamp, topic=None):
        """Get the next entry after a given timestamp."""
        if not self.reader:
            self._logger.warning('get_entry_after - ' + WRITE_ONLY_MSG)
            return None

        index = self._get_index()
        if index is not None:
            if topic:
                if topic in index:
                    hit = index.entry_after(topic, timestamp.nanoseconds)
                    if hit is None:
                        return None
                    data, entry_timestamp = hit
                    return Entry(topic, data, entry_timestamp)
                else:
                    # The index knows every message of the bag: a topic it does not
                    # list holds no message here, no need to read the bag to learn that.
                    return None
            else:
                hit = index.any_timestamp_after(timestamp.nanoseconds)
                if hit is None:
                    return None
                _, topic = hit
                entry = index.entry_after(topic, timestamp.nanoseconds)
                if entry is None:
                    return None
                data, entry_timestamp = entry
                return Entry(topic, data, entry_timestamp)

        self.reader.set_read_order(rosbag2_py.ReadOrder(reverse=False))
        self.reader.seek(timestamp.nanoseconds + 1)

        # Set filter for topic of string type
        if topic:
            storage_filter = StorageFilter(topics=[topic])
            self.reader.set_filter(storage_filter)

        result = self.read_next() if self.reader.has_next() else None
        # No filter
        self.reader.reset_filter()
        return result

    def get_entry_timestamp(self, timestamp: Time, topic: str | None = None) -> int | None:
        """
        Get the timestamp in nanoseconds of the entry at or before a timestamp.

        This is the fast twin of get_entry(): when the bag has a message index,
        the answer comes from the index and no message payload is read at all.

        :param timestamp: stamp to look for
        :param topic: topic to query; all topics of the bag if None
        :returns: timestamp of the entry in nanoseconds; None if there is none
        """
        if not self.reader:
            self._logger.warning('get_entry_timestamp - ' + WRITE_ONLY_MSG)
            return None

        index = self._get_index()
        if index is not None:
            if topic is None:
                hit = index.any_timestamp_at_or_before(timestamp.nanoseconds)
                return hit[0] if hit is not None else None
            elif topic in index:
                return index.timestamp_at_or_before(topic, timestamp.nanoseconds)
            # The index knows every message of the bag: a topic it does not
            # list holds no message here, no need to read the bag to learn that.
            return None

        entry = self.get_entry(timestamp, topic)
        return entry.timestamp if entry else None

    def get_entry_timestamp_after(self, timestamp: Time, topic: str | None = None) -> int | None:
        """
        Get the timestamp in nanoseconds of the next entry after a timestamp.

        This is the fast twin of get_entry_after(). See get_entry_timestamp() for details.

        :param timestamp: stamp to look for
        :param topic: topic to query; all topics of the bag if None
        :returns: timestamp of the entry in nanoseconds; None if there is none
        """
        if not self.reader:
            self._logger.warning('get_entry_timestamp_after - ' + WRITE_ONLY_MSG)
            return None

        index = self._get_index()
        if index is not None:
            if topic is None:
                hit = index.any_timestamp_after(timestamp.nanoseconds)
                return hit[0] if hit is not None else None
            elif topic in index:
                return index.timestamp_after(topic, timestamp.nanoseconds)
            return None

        entry = self.get_entry_after(timestamp, topic)
        return entry.timestamp if entry else None

    def get_entries_in_range(self, t_start: Time, t_end: Time,
                             topic: Optional[Union[str, Iterable[str]]] = None,
                             progress_cb: Optional[Callable[[int], None]] = None) \
            -> Optional[List[Entry]]:
        """
        Get a list of all entries in a given time range, sorted by receive stamp.

        Do not use this function for large bags. It will load all entries into memory. Use
        entries_in_range_generator() instead and process the data as they are returned.

        :param t_start: stamp to start at, ''rclpy.time.Time''
        :param t_end: stamp to end at, ''rclpy.time.Time''
        :param topic: topic or list of topics to query (if None, all topics are), ''list(str)''
        :param progress_cb: callback function to report progress, called once per each percent.
        :returns: entries in the bag file, ''list(Entry)''
        """
        if not self.reader:
            self._logger.warning('get_entries_in_range - ' + WRITE_ONLY_MSG)
            return None

        return list(self.entries_in_range_generator(t_start, t_end, topic, progress_cb))

    def entries_timestamps_in_range(self, t_start: Time, t_end: Time,
                                    topic: str | Iterable[str] | None = None) \
            -> dict[str, Sequence[int]] | None:
        """
        Get the message timestamps in a given time range, sorted by receive stamp.

        This uses the message index of the bag when available, avoiding a full
        read of the bag. When the bag has no such index, None is returned and
        the caller is expected to fall back to entries_in_range_generator().

        :param t_start: stamp to start at
        :param t_end: stamp to end at
        :param topic: topic or list of topics to query (if None, all topics are)
        :returns: map of topic to sorted timestamps in nanoseconds, or None
        """
        if not self.reader:
            self._logger.warning('entries_timestamps_in_range - ' + WRITE_ONLY_MSG)
            return None

        index = self._get_index()
        if index is None:
            return None

        if isinstance(topic, Iterable) and not isinstance(topic, str):
            topics = topic
        elif topic is not None:
            topics = [topic]
        else:
            topics = index.topics()

        timestamps = {}
        for topic_name in topics:
            stamps = index.timestamps_in_range(
                topic_name, t_start.nanoseconds, t_end.nanoseconds)
            if stamps:
                timestamps[topic_name] = stamps
        return timestamps

    def entries_in_range_generator(self, t_start: Time, t_end: Time,
                                   topic: Optional[Union[str, Iterable[str]]] = None,
                                   progress_cb: Optional[Callable[[int], None]] = None) \
            -> Iterator[Entry]:
        """
        Get a generator of all entries in a given time range, sorted by receive stamp.

        :param t_start: stamp to start at, ''rclpy.time.Time''
        :param t_end: stamp to end at, ''rclpy.time.Time''
        :param topic: topic or list of topics to query (if None, all topics are), ''list(str)''
        :param progress_cb: callback function to report progress, called once per each percent.
        :returns: generator of entries in the bag file, ''Generator(Entry)''
        """
        if not self.reader:
            self._logger.warning('entries_in_range_generator - ' + WRITE_ONLY_MSG)
            return

        if isinstance(topic, Iterable) and not isinstance(topic, str):
            topics = topic
        else:
            topics = [topic] if topic is not None else []

        self.reader.set_read_order(rosbag2_py.ReadOrder(reverse=False))
        self.reader.set_filter(rosbag2_py.StorageFilter(topics=topics))
        self.reader.seek(t_start.nanoseconds)
        if progress_cb is not None:
            num_entries = 0
            progress = 0
            estimated_num_entries = self.estimate_num_entries_in_range(t_start, t_end, topic)

        while self.reader.has_next():
            next_entry = self.read_next()
            if next_entry.timestamp <= t_end.nanoseconds:
                if progress_cb is not None:
                    num_entries += 1
                    new_progress = bag_helper.progress_percent(
                        num_entries, estimated_num_entries)
                    if new_progress != progress:
                        progress_cb(new_progress)
                        progress = new_progress
                yield next_entry
            else:
                break

        # No filter
        self.reader.reset_filter()

        if progress_cb is not None and progress != 100:
            progress_cb(100)

        return

    def estimate_num_entries_in_range(self, t_start: Time, t_end: Time,
                                      topic: Optional[Union[str, Iterable[str]]] = None) -> int:
        """
        Estimate the number of entries in the given time range.

        The computation is only approximate, based on the assumption that messages are distributed
        evenly across the whole bag on every topic.

        :param t_start: stamp to start at, ''rclpy.time.Time''
        :param t_end: stamp to end at, ''rclpy.time.Time''
        :param topic: topic or list of topics to query (if None, all topics are), ''list(str)''
        :returns: the approximate number of entries, ''int''
        """
        if not self.reader:
            self._logger.warning('estimate_num_entries_in_range - ' + WRITE_ONLY_MSG)
            return 0

        if isinstance(topic, Iterable) and not isinstance(topic, str):
            topics = topic
        else:
            topics = [topic] if topic is not None else []

        # Crop the range to the bag time range
        if t_start > self.get_latest_timestamp() or t_end < self.get_earliest_timestamp():
            return 0
        t_start = max(t_start, self.get_earliest_timestamp())
        t_end = min(t_end, self.get_latest_timestamp())

        num_messages = 0
        for t_info in self.metadata.topics_with_message_count:
            if t_info.topic_metadata.name in topics:
                num_messages += t_info.message_count

        if t_end == t_start:
            return 1 if num_messages > 0 else 0

        range_duration = bag_helper.to_sec(t_end - t_start)
        bag_duration = bag_helper.to_sec(
            self.get_latest_timestamp() - self.get_earliest_timestamp())
        # All messages of a bag with a single message, or with several messages with the
        # same timestamp, are at one instant; assume that the range contains it.
        fraction = range_duration / bag_duration if bag_duration > 0.0 else 1.0

        return int(fraction * num_messages)

    def read_next(self):
        topic, data, timestamp, _ = self.reader.read_next_ext()
        return Entry(topic, data, timestamp)

    def deserialize_entry(self, entry):
        """Deserialize a bag entry into its corresponding ROS message."""
        msg_type_name = self.get_topic_type(entry.topic)
        try:
            msg_type = get_message(msg_type_name)
        except (AttributeError, ImportError) as ex:
            # The package providing the message type is typically not installed in the
            # current environment. Raise a descriptive error instead of the raw import
            # error so that the caller can report the actual problem to the user.
            raise MessageTypeUnavailableError(
                f'Message type "{msg_type_name}" of topic "{entry.topic}" is not available '
                f'in the current environment: {ex}') from ex
        ros_message = deserialize_message(entry.data, msg_type)
        return (ros_message, msg_type_name)
