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

import abc
from array import array
from bisect import bisect_left, bisect_right
from dataclasses import dataclass
from itertools import pairwise
from pathlib import Path
from typing import Callable, Self, Sequence, SupportsInt

from rosbag2_py import BagMetadata, SequentialCompressionReader, SequentialReader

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


BagReader = SequentialReader | SequentialCompressionReader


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


MessageIndexArrayData = tuple[array[int], array[int], array[int]]
"""
The timestamps, message locations and per-message offsets of the messages of
one topic, as parallel arrays. The positions used by the queries of
:class:`BagIndex` are indices into these arrays.

Implementations are not forced to use this representation, but most of them will use it.
"""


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
