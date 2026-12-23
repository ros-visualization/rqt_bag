# Copyright 2026 Open Robotics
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
#    * Neither the name of the copyright holder nor the names of its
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

# SPDX-License-Identifier: BSD-3-Clause
# SPDX-FileCopyrightText: Open Robotics

"""
Storage-independent message index of a bag.

rqt_bag needs two things from a bag very often and for every one of its
topics: the list of message timestamps (to draw the topic histories and to
move the playhead), and occasionally the payload of one specific message (to
display or publish it). Reading them through a storage plugin means reading
the message payloads, which is slow.

Supported storage backends may provide a message index that supports querying
timestamps without reading the message payloads.

To implement an index backend, export an rqt_bag plugin based on BagIndexPlugin class.
"""

from __future__ import annotations

import abc
from array import array
from bisect import bisect_left, bisect_right
from dataclasses import dataclass
from enum import auto, Enum
from pathlib import Path
import time
from typing import Callable, Generic, Sequence, SupportsInt, Tuple, TypeVar, Union

from rclpy import logging
from rosbag2_py import BagMetadata, SequentialCompressionReader, SequentialReader

from rqt_bag._compat import override
from rqt_bag._compat import pairwise
from rqt_bag._compat import Self
from rqt_bag.zstd import decompress, has_zstd, is_zstd_compressed, unavailable_reason, ZstdError


@dataclass(frozen=True)
class IndexStats:
    """Size of an index, for logging and diagnostics."""

    num_topics: int
    num_messages: int


class BagIndexError(Exception):
    """Raised when an operation with the bag index fails."""


class BagNotSupported(BagIndexError):
    """Raised when a bag cannot be indexed by a given index backend."""

    def __init__(self, message: str | None = None):
        super().__init__(message or 'the bag is not supported by this index backend')


BagReader = Union[SequentialReader, SequentialCompressionReader]


class BagIndex(abc.ABC):
    """
    Index allowing fast access to the message timestamps of a bag.

    Timestamps are nanoseconds since the UTC epoch, as stored in the bag.

    Position values are internal to the index and specify the index of the message
    in a topic's _timestamps() list.

    Implementations must be safe to use from several threads at once: rqt_bag
    resolves the playhead in the GUI thread and reads payloads in one loader
    thread per topic.
    """

    def __init__(self,
                 bag_path: Path | str,
                 bag_metadata: BagMetadata,
                 bag_reader: BagReader,
                 progress_cb: Callable[[int], None] | None = None):
        """
        Load the index.

        :param bag_path: path to the bag folder (file path or URI)
        :param bag_metadata: metadata of the bag file
        :param bag_reader: reader for the bag file (already opened)
        :param progress_cb: callback to report progress of the index loading
        :raises BagNotSupported: if the bag file is not supported by this index backend
        :raises BagIndexError: when any errors occurred while reading the index
        """
        self._bag_path: Path = bag_path if isinstance(bag_path, Path) else Path(bag_path)
        """Path to the bag folder."""
        self._bag_metadata: BagMetadata = bag_metadata
        """Metadata of the bag file."""
        self._bag_reader: BagReader = bag_reader
        """Reader for the bag file (already opened)."""
        self._progress_cb: Callable[[int], None] | None = progress_cb
        """Callback to report progress of the index loading."""

        self._last_progress: int | None = None
        """Last reported progress value."""

        self._has_zstd_message_compression = \
            (bag_metadata.compression_mode.upper() == 'MESSAGE'
             and (bag_metadata.compression_format or '').lower() == 'zstd')

        if not type(self).is_bag_supported(self._bag_path, bag_metadata):
            raise BagNotSupported(
                f'{type(self).__name__} cannot index a '
                f'{bag_metadata.storage_identifier} bag')

        if self._has_zstd_message_compression and not has_zstd():
            raise BagNotSupported(
                f'messages are ZSTD compressed, {unavailable_reason()}')

    @staticmethod
    @abc.abstractmethod
    def is_bag_supported(bag_path: Path, bag_metadata: BagMetadata) -> bool:
        """Whether the bag file is supported by this index backend."""

    @abc.abstractmethod
    def topics(self) -> list[str]:
        """Return the names of all topics that hold at least one message. Should be cached."""

    @abc.abstractmethod
    def _timestamps(self, topic: str) -> Sequence[int]:
        """Return the timestamps of a topic, sorted ascending, in nanoseconds. Should be cached."""

    @abc.abstractmethod
    def _message_at(self, topic: str, position: int) -> bytes:
        """Return the serialized and compressed payload of the message at the given position."""

    def close(self) -> None:
        """Release whatever the backend holds open; may be called more than once."""

    def __contains__(self, topic: str | None) -> bool:
        if topic is None:
            return False
        return bool(self._timestamps(topic))

    def __len__(self) -> int:
        return len(self.topics())

    def _progress(self, progress: SupportsInt) -> None:
        """Report progress of the index loading."""
        if self._progress_cb is not None:
            progress_int = int(max(0, min(progress, 100)))
            if progress_int != self._last_progress:
                self._progress_cb(progress_int)
                self._last_progress = progress_int

    def stats(self) -> IndexStats:
        """Return the number of indexed topics and messages."""
        topics = self.topics()
        return IndexStats(len(topics), sum(len(self._timestamps(topic)) for topic in topics))

    def timestamps(self, topic: str) -> Sequence[int]:
        """Return the timestamps of all messages of a topic, in nanoseconds."""
        return self._timestamps(topic)

    def timestamps_in_range(self, topic: str, start_ns: int, end_ns: int) -> Sequence[int]:
        """Return the timestamps of a topic in [start_ns, end_ns]."""
        stamps = self._timestamps(topic)
        if not stamps:
            return ()
        lo = bisect_left(stamps, start_ns)
        hi = bisect_right(stamps, end_ns, lo=lo)
        return stamps[lo:hi]

    def _position_at_or_before(self, topic: str, timestamp_ns: int) -> int | None:
        """Return the position of the last message at or before the timestamp."""
        stamps = self._timestamps(topic)
        if not stamps:
            return None
        position = bisect_right(stamps, timestamp_ns) - 1
        return position if position >= 0 else None

    def _position_after(self, topic: str, timestamp_ns: int) -> int | None:
        """Return the position of the first message after the timestamp."""
        stamps = self._timestamps(topic)
        if not stamps:
            return None
        position = bisect_right(stamps, timestamp_ns)
        return position if position < len(stamps) else None

    def _entry_at(self, topic: str, position: int | None) -> tuple[bytes, int] | None:
        if position is None:
            return None
        stamp = self._timestamps(topic)[position]
        message = self._message_at(topic, position)
        return self._decompress_if_needed(message), stamp

    def timestamp_at_or_before(self, topic: str, timestamp_ns: int) -> int | None:
        """Return the timestamp of the last message at or before the timestamp."""
        position = self._position_at_or_before(topic, timestamp_ns)
        return None if position is None else self._timestamps(topic)[position]

    def timestamp_after(self, topic: str, timestamp_ns: int) -> int | None:
        """Return the timestamp of the first message after the timestamp."""
        position = self._position_after(topic, timestamp_ns)
        return None if position is None else self._timestamps(topic)[position]

    def any_timestamp_at_or_before(self, timestamp_ns: int) -> tuple[int, str] | None:
        """Return the latest timestamp of any topic at or before the timestamp."""
        latest = None
        for topic in self.topics():
            stamp = self.timestamp_at_or_before(topic, timestamp_ns)
            if stamp is not None and (latest is None or stamp > latest[0]):
                latest = stamp, topic
        return latest

    def any_timestamp_after(self, timestamp_ns: int) -> tuple[int, str] | None:
        """Return the earliest timestamp of any topic after the timestamp."""
        earliest = None
        for topic in self.topics():
            stamp = self.timestamp_after(topic, timestamp_ns)
            if stamp is not None and (earliest is None or stamp < earliest[0]):
                earliest = stamp, topic
        return earliest

    def entry_at_or_before(self, topic: str, timestamp_ns: int) -> tuple[bytes, int] | None:
        """Return (payload, timestamp) of the last message at or before the timestamp."""
        return self._entry_at(topic, self._position_at_or_before(topic, timestamp_ns))

    def entry_after(self, topic: str, timestamp_ns: int) -> tuple[bytes, int] | None:
        """Return (payload, timestamp) of the first message after the timestamp."""
        return self._entry_at(topic, self._position_after(topic, timestamp_ns))

    def entry_at(self, topic: str, timestamp_ns: int) -> tuple[bytes, int] | None:
        """Return (payload, timestamp) of the message with exactly this timestamp."""
        position = self._position_at_or_before(topic, timestamp_ns)
        if position is None or self._timestamps(topic)[position] != timestamp_ns:
            return None
        return self._entry_at(topic, position)

    def message_at(self, topic: str, timestamp_ns: int) -> bytes | None:
        """Return the payload of the message with exactly this timestamp."""
        position = self._position_at_or_before(topic, timestamp_ns)
        if position is None or self._timestamps(topic)[position] != timestamp_ns:
            return None
        message = self._message_at(topic, position)
        return self._decompress_if_needed(message)

    def _decompress_if_needed(self, message: bytes) -> bytes:
        if self._has_zstd_message_compression and is_zstd_compressed(message):
            try:
                return decompress(message)
            except ZstdError as e:
                raise BagIndexError(f'Failed to decompress message: {e}') from e
        return message

    def __enter__(self) -> Self:
        return self

    def __exit__(self, exc_type, exc_value, traceback) -> None:
        self.close()


class BagIndexPlugin(abc.ABC):
    """Base class for bag index plugins."""

    def __init__(self):
        # We have to define empty init; the plugin loader inspects the class' __code__ and if we
        # did not define the empty init, the class would have a default C-defined init which has
        # not __code__
        pass

    @abc.abstractmethod
    def get_plugin_class(self) -> type[BagIndex]:
        """Return the BagIndex class that this plugin implements."""


MessageIndexArrayData = Tuple[array, array, array]
"""
The timestamps, message locations and per-message offsets of the messages of
one topic, as parallel arrays. The positions used by the queries of
:class:`BagIndex` are indices into these arrays.

Implementations are not forced to use this representation, but most of them will use it.

A location addresses a message within the file it was written to: the index of
that file in the bag is in its high bits and the location the storage of the bag
uses to find the message within the file in its low ones, see
:func:`unpack_message_location`.  The offsets are opaque to this module as well:
they are handed back to :meth:`ArrayBackedIndexFile.read_message` together with the location.
"""

LOCATION_BITS = 32
"""Number of bits of a packed message location that address the file."""

MAX_LOCATIONS_PER_FILE = 1 << LOCATION_BITS
"""Number of distinct locations a single file of a bag can address."""


def unpack_message_location(location: int) -> tuple[int, int]:
    """Split a message location into the index of its file and its place in that file."""
    return location >> LOCATION_BITS, location & (MAX_LOCATIONS_PER_FILE - 1)


def array_from_bytes(data: bytes) -> array[int]:
    """Return an array of 64 bit integers holding the bytes of such integers."""
    values: array[int] = array('q')
    values.frombytes(data)
    return values


_NUMPY = None
_NUMPY_UNAVAILABLE = False


def _load_numpy():
    """Return the numpy module, or None if it is not installed."""
    global _NUMPY, _NUMPY_UNAVAILABLE
    if _NUMPY is None and not _NUMPY_UNAVAILABLE:
        try:
            import numpy
        except ImportError:
            _NUMPY_UNAVAILABLE = True
        else:
            _NUMPY = numpy
    return _NUMPY


def sorted_topic_index(segments: Sequence[MessageIndexArrayData]) -> MessageIndexArrayData:
    """
    Combine the arrays of one topic of a bag into arrays sorted by timestamp.

    :param segments: the timestamps, locations and offsets of the topic in each
        file of the bag, in the order the messages appear in that file
    :return: the same values sorted by timestamp, then by location and offset,
        which is the order the storage plugin reader would return them in
    """
    if len(segments) == 0:
        return array('q'), array('q'), array('q')
    if len(segments) == 1:
        stamps, locations, offsets = segments[0]
    else:
        stamps, locations, offsets = array('q'), array('q'), array('q')
        for segment in segments:
            stamps.extend(segment[0])
            locations.extend(segment[1])
            offsets.extend(segment[2])

    if _is_sorted(stamps):
        # Messages written in timestamp order is the common case, and then the
        # order of the files is already the order of the reader.
        return stamps, locations, offsets

    numpy = _load_numpy()
    if numpy is not None:
        # Sorting the arrays keeps Python from creating an object per message and
        # per array, and lexsort() compares the last key first.
        values = tuple(numpy.frombuffer(array_, dtype=numpy.int64)
                       for array_ in (stamps, locations, offsets))
        order = numpy.lexsort(values[::-1])
        stamps, locations, offsets = (
            array_from_bytes(value[order].tobytes()) for value in values)
        return stamps, locations, offsets

    # Sorting the triples of the three arrays sorts them the same way, at the
    # price of building one tuple and three integers per message
    stamps, locations, offsets = zip(*sorted(zip(stamps, locations, offsets)))
    return array('q', stamps), array('q', locations), array('q', offsets)


def _is_sorted(stamps: array[int]) -> bool:
    """Whether the values are already in ascending order."""
    numpy = _load_numpy()
    if numpy is not None:
        # comparing the arrays directly would be a lexicographic comparison, so
        # look at the same memory as a numpy view
        values = numpy.frombuffer(stamps, dtype=numpy.int64)
        return bool(numpy.all(values[1:] >= values[:-1]))
    # pairwise() does not copy the array and all() gives up on the first pair out
    # of order, which happens early for the topics that do need sorting
    return all(later >= earlier for earlier, later in pairwise(stamps))


class ArrayBackedIndexFile(abc.ABC):
    """
    One file of a bag that an :class:`ArrayBackedIndex` indexes and reads from.

    The file knows how to list the messages it holds without reading their
    payloads, and how to read the payload of one of them once the index says
    which one is wanted.

    Implementations must be safe to use from several threads at once.
    """

    @abc.abstractmethod
    def parse_message_indexes(
        self,
        file_index: int,
        progress_cb: Callable[[int], None] | None = None,
    ) -> dict[str, MessageIndexArrayData]:
        """
        Read the location of every message of this file, per topic.

        :param file_index: index of this file in the bag, to pack into the
            location of every message of `MessageIndexArrayData`
        :param progress_cb: callback to report the progress of this file to, if
            the file can tell how far it is
        :return: the arrays of every topic that holds a message in this file, in
            the order the messages appear in the file
        :raises BagIndexError: if the file holds no valid message index
        """

    @abc.abstractmethod
    def read_message(self, location: int, offset: int) -> bytes:
        """
        Return the serialized payload of the message at that location.

        :param location: the place within this file the message index reported,
            with the index of the file already stripped off
        :param offset: the offset the message index reported with that location
        :raises BagIndexError: if the message cannot be read
        """

    @abc.abstractmethod
    def close(self) -> None:
        """Release whatever the file holds open; may be called more than once."""

    @property
    def progress_weight(self) -> float:
        """
        Estimate the time spent in :meth:`parse_message_indexes` for this file.

        The number does not need to be normalized, but all files should use the same scale.
        """
        return 1.0


IndexFileType = TypeVar('IndexFileType', bound=ArrayBackedIndexFile)


class ArrayBackedIndex(BagIndex, Generic[IndexFileType]):
    """
    Bag index that keeps the messages of every topic in parallel arrays.

    An implementation reads, once and per file of the bag, the timestamp and the
    location of every message the file holds (:class:`ArrayBackedIndexFile`), and hands the
    arrays to this class. This class merges the arrays of the files of a bag into
    one sorted set of arrays per topic, which is what answers the queries of
    :class:`BagIndex`, and forwards the payload reads of the messages to the file
    each message is in.

    An implementation therefore only has to say what it indexes and how a file of
    it is opened: :meth:`is_bag_supported`, :meth:`_get_relevant_paths` and
    :meth:`_open_file`. Everything that can go wrong while opening the files or
    reading their indexes is reported as :class:`BagNotSupported`, so that the bag
    is read through its storage plugin instead.
    """

    MAX_FILES: int = 1 << (63 - LOCATION_BITS)
    """
    Most files a bag may be made of to be indexed at all.

    A backend can lower this; it cannot raise it past what a message location
    can address, since the index of a file is packed into its location.
    """

    files: list[IndexFileType]
    """The files of the bag this index reads the messages of, in bag order."""

    _topics: dict[str, MessageIndexArrayData]
    """The arrays of every topic that holds at least one message, by topic name."""

    class LoadPhase(Enum):
        """Phases of index loading progress."""

        START = auto()
        OPEN = auto()
        INDEX_PARSE = auto()
        INDEX_BUILD = auto()
        INDEX_FINISHED = auto()

    def __init__(self,
                 bag_path: Path | str,
                 bag_metadata: BagMetadata,
                 bag_reader: BagReader,
                 progress_cb: Callable[[int], None] | None = None):
        """
        Build the index of all files of the bag.

        :param bag_path: path to the bag folder (file path or URI)
        :param bag_metadata: metadata of the bag file
        :param bag_reader: reader for the bag file (already opened)
        :param progress_cb: callback to report progress of the index loading
        :raises BagNotSupported: if the bag cannot be indexed by this backend
        :raises BagIndexError: when any errors occurred while reading the index
        """
        # what close() and the queries of this class need must exist before the
        # first thing that can raise
        self._logger = logging.get_logger(f'rqt_bag.{type(self).__name__}')
        self.files = []
        self._topics = {}

        t_start = time.perf_counter()

        super().__init__(bag_path, bag_metadata, bag_reader, progress_cb)

        paths = [self._bag_path.joinpath(path) for path in
                 type(self)._get_relevant_paths(bag_metadata)]
        if len(paths) > self.MAX_FILES:
            raise BagNotSupported(f'the bag is made of {len(paths)} files, '
                                  f'at most {self.MAX_FILES} can be indexed')

        t_open = time.perf_counter()
        self._log_phase(ArrayBackedIndex.LoadPhase.START, t_open - t_start)

        try:
            for path in paths:
                file = self._open_file(path)
                self.files.append(file)
                self._file_opened(file)
        except BagNotSupported:
            self.close()
            raise
        except Exception as e:
            self.close()
            raise BagNotSupported(f'failed to open the files of the bag: {e}') from e
        t_indexes = time.perf_counter()
        self._log_phase(ArrayBackedIndex.LoadPhase.OPEN, t_indexes - t_open)

        try:
            indexes_per_file = self._parse_message_indexes()
        except BagNotSupported:
            self.close()
            raise
        except Exception as e:
            self.close()
            raise BagNotSupported(f'failed to parse the message indexes: {e}') from e
        t_arrays = time.perf_counter()
        self._log_phase(ArrayBackedIndex.LoadPhase.INDEX_PARSE, t_arrays - t_indexes)

        for topic in sorted({topic for indexes in indexes_per_file for topic in indexes}):
            self._topics[topic] = sorted_topic_index(
                [indexes[topic] for indexes in indexes_per_file if topic in indexes])
        t_end = time.perf_counter()

        self._log_phase(ArrayBackedIndex.LoadPhase.INDEX_BUILD, t_end - t_arrays)

        self._log_phase(ArrayBackedIndex.LoadPhase.INDEX_FINISHED, t_end - t_start)

    @abc.abstractmethod
    def _open_file(self, path: Path) -> IndexFileType:
        """
        Open one file of the bag.

        :raises BagNotSupported: if this file makes the bag unindexable
        :raises BagIndexError: if the file cannot be read
        """

    @staticmethod
    @abc.abstractmethod
    def _get_relevant_paths(bag_metadata: BagMetadata) -> list[str]:
        """Return the paths of the files that are relevant to this index backend."""

    def _file_opened(self, file: IndexFileType) -> None:
        """
        Check a file that was just opened.

        If it shows the bag is not indexable, raise an exception.

        :raises BagNotSupported: if this file makes the bag unindexable
        """

    def _log_phase(self, phase: 'ArrayBackedIndex.LoadPhase', seconds: float) -> None:
        """Report what one phase of the index parsing did."""
        if phase == ArrayBackedIndex.LoadPhase.START:
            self._logger.debug('Reading message index')
        elif phase == ArrayBackedIndex.LoadPhase.OPEN:
            self._logger.debug(
                f'Opened {len(self.files)} files in {seconds:.3f} s')
        elif phase == ArrayBackedIndex.LoadPhase.INDEX_PARSE:
            self._logger.debug(f'Index files parsed in {seconds:.3f} s')
        elif phase == ArrayBackedIndex.LoadPhase.INDEX_BUILD:
            self._logger.debug(f'Index arrays built in {seconds:.3f} s')
        elif phase == ArrayBackedIndex.LoadPhase.INDEX_FINISHED:
            stats = self.stats()
            self._logger.debug(
                f'Indexed {stats.num_messages} messages of {stats.num_topics} topics of '
                f'{self._bag_path} in {seconds:.3f} s')

    def _file_progress_cb(self, base: float, share: float) -> Callable[[int], None] | None:
        """Return the callback that reports the progress of one file as its share."""
        if self._progress_cb is None:
            return None

        def report(progress: int) -> None:
            self._progress(base + progress / 100.0 * share)

        return report

    def _parse_message_indexes(self) -> list[dict[str, MessageIndexArrayData]]:
        """
        Read the message index of every file of the bag and merge the counts.

        :raises BagNotSupported: if the files hold fewer messages than the
            metadata of the bag announces
        """
        weights = [max(file.progress_weight, 0.0) for file in self.files]
        total_weight = sum(weights) or len(self.files)

        indexes_per_file: list[dict[str, MessageIndexArrayData]] = []
        num_indexed_messages: int = 0
        reported_progress: float = 0.0
        self._progress(0)
        for file_index, file in enumerate(self.files):
            # report the progress of this file as its share of the whole build
            progress_share = weights[file_index] / total_weight * 100.0
            indexes = file.parse_message_indexes(
                file_index, self._file_progress_cb(reported_progress, progress_share))
            indexes_per_file.append(indexes)
            num_indexed_messages += sum(len(topic_index[0]) for topic_index in indexes.values())
            reported_progress += progress_share
            self._progress(reported_progress)
        self._progress(100)

        # check that the index has at least as many items as the metadata say
        if num_indexed_messages < self._bag_metadata.message_count:
            raise BagNotSupported(f'index has {num_indexed_messages} messages, '
                                  f'which is fewer than '
                                  f'{self._bag_metadata.message_count} from metadata')
        return indexes_per_file

    @override
    def close(self) -> None:
        for file in self.files:
            file.close()

    @override
    def topics(self) -> list[str]:
        """Return the topics that hold at least one message in the indexed files."""
        return list(self._topics)

    @override
    def _timestamps(self, topic: str) -> Sequence[int]:
        topic_index = self._topics.get(topic)
        return () if topic_index is None else topic_index[0]

    @override
    def _message_at(self, topic: str, position: int) -> bytes:
        _, locations, offsets = self._topics[topic]
        file_index, location = unpack_message_location(locations[position])
        return self.files[file_index].read_message(location, offsets[position])
