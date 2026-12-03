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
from bisect import bisect_left, bisect_right
from dataclasses import dataclass
from pathlib import Path
from typing import Self, Sequence

from rosbag2_py import BagMetadata, SequentialCompressionReader, SequentialReader


@dataclass(frozen=True)
class IndexStats:
    """Size of an index, for logging and diagnostics."""

    num_topics: int
    num_messages: int


class BagIndexError(Exception):
    """Raised when an operation with the bag index fails."""


class BagNotSupported(Exception):
    """Raised when an operation with the bag index fails."""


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

    def __init__(self, bag_path: Path | str, bag_metadata: BagMetadata, bag_reader: BagReader):
        """
        Load the index.

        :param bag_path: path to the bag folder (file path or URI)
        :param bag_metadata: metadata of the bag file
        :param bag_reader: reader for the bag file (already opened)
        :raises BagNotSupported: if the bag file is not supported by this index backend
        :raises BaxIndexError: when any errors occurred while reading the index
        """
        self._bag_path: Path = bag_path if isinstance(bag_path, Path) else Path(bag_path)
        """Path to the bag folder."""
        self._bag_metadata: BagMetadata = bag_metadata
        """Metadata of the bag file."""
        self._bag_reader: BagReader = bag_reader
        """Reader for the bag file (already opened)."""

        if not type(self).is_bag_supported(self._bag_path, bag_metadata):
            raise BagNotSupported()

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
        """Return the serialized payload of the message at the given valid position."""

    def close(self) -> None:
        """Release whatever the backend holds open; may be called more than once."""

    def __contains__(self, topic: str | None) -> bool:
        if topic is None:
            return False
        return bool(self._timestamps(topic))

    def __len__(self) -> int:
        return len(self.topics())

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
        return self._message_at(topic, position), self._timestamps(topic)[position]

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
        return self._message_at(topic, position)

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
