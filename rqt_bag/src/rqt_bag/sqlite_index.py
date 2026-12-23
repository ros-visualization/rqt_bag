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
SQLite3 implementation of the :class:`~rqt_bag.bag_index.BagIndex` interface.

rosbag2's SQLite3 storage keeps every message of a bag in a single
``messages`` table, with one row per message: an integer primary key, the
topic, the timestamp and the serialized payload, plus an SQL index over the
timestamp column.  Listing the timestamps of a topic is therefore efficient.

The table nevertheless holds one row per message, and asking SQLite for one
row per message is what makes building the index slow: Python builds a tuple
and two integers for every message of the bag.  The query below therefore
leaves the work that repeats per message to SQLite, which groups the messages
by topic itself and returns the timestamps and row ids of a topic packed into
one hexadecimal string.  Python turns such a string into arrays with two
bulk operations, so the cost of building the index scales with the number of
topics of the file, and not with the number of messages it holds.

One value cannot, however, grow past SQLite's ``SQLITE_LIMIT_LENGTH``, and
``group_concat()`` fails the whole query when it gets there. A file with more
messages than fit into one such string is therefore asked for them in batches
of rowids, whose packed strings Python concatenates again.
"""

from __future__ import annotations

from pathlib import Path
import sqlite3
import struct
import sys
import threading
from typing import Callable

from rclpy import logging
from rosbag2_py import BagMetadata

from rqt_bag._compat import override
from rqt_bag.bag_index import (
    array_from_bytes, ArrayBackedIndex, ArrayBackedIndexFile, BagIndex, BagIndexError,
    BagIndexPlugin, BagNotSupported, LOCATION_BITS, MessageIndexArrayData)

_logger = logging.get_logger('rqt_bag.SQLiteIndex')

_SELECT_TOPICS = 'SELECT id, name FROM topics'
# Reading a single row of the schema is what tells whether the database can be
# read at all: connecting succeeds even when the first read would fail.
_SELECT_SCHEMA = 'SELECT COUNT(*) FROM sqlite_master'
# The largest row id of the table, which the minimum/maximum optimization answers
# without a scan.  It is an upper bound of the number of messages, as the row ids
# of a bag are never reused, so asking for it is cheap and never underestimates.
_SELECT_MAX_ROWID = 'SELECT MAX(ROWID) FROM messages'
# The timestamp and row id of every message of a topic of one batch of rowids,
# which printf() writes as 16 hexadecimal digits per integer and group_concat()
# collects into one string.  A batch is a contiguous range of rowids, so the
# message index of a topic is the concatenation of the strings of the batches,
# in the order of the batches, and the range of a batch keeps a string as short
# as the batch is small (see :meth:`_SqliteFile._messages_per_batch`).
_PACKED_MESSAGES = "printf('%016x%016x', timestamp, ROWID)"
_SELECT_MESSAGES = ('SELECT topic_id, COUNT(*), group_concat(' + _PACKED_MESSAGES +
                    ", '') FROM messages WHERE ROWID >= ? AND ROWID < ? GROUP BY topic_id")
_SELECT_MESSAGE = 'SELECT data FROM messages WHERE ROWID = ?'
# hexadecimal characters of one packed message: the timestamp and the row id
_PACKED_DIGITS = 32
# the read and write version of the log of a database, in its header
_HEADER_LOG_VERSION = 18
_WAL_LOG_VERSION = b'\x02\x02'
# A batch is kept a factor of this below SQLITE_LIMIT_LENGTH, the length SQLite
# refuses: one topic can hold all messages of a batch, and a packed message index
# that comes back shorter than announced is refused rather than trusted.
_LENGTH_FACTOR = 8
# Largest number of messages of one batch, whatever SQLITE_LIMIT_LENGTH allows,
# to keep the string of one topic of one batch a few hundred megabytes at most.
_MAX_MESSAGES_PER_BATCH = 10_000_000
# printf() writes numbers as big-endian, while the
# arrays of the index hold integers in the byte order of the machine
_SWAP_BYTES = sys.byteorder == 'little'
_PACK_I64: Callable[[int], bytes] = struct.Struct('@q').pack
# The default SQLITE_MAX_LENGTH of SQLite, used when the actual limit cannot be
# queried (https://www.sqlite.org/limits.html). Overestimating the limit only
# makes an oversized query fail, and such a bag is read without an index.
_DEFAULT_LENGTH_LIMIT = 1_000_000_000


class SqliteIndexError(BagIndexError):
    """Raised when a file is not a rosbag2 SQLite3 bag this module can index."""


def _length_limit(connection: sqlite3.Connection) -> int:
    """Get the maximum length of SQLite strings."""
    # Connection.getlimit is available since Python 3.11. Older Pythons will
    # use the default.
    getlimit = getattr(connection, 'getlimit', None)
    if getlimit is None:
        return _DEFAULT_LENGTH_LIMIT
    return getlimit(sqlite3.SQLITE_LIMIT_LENGTH)


class _SqliteFile(ArrayBackedIndexFile):
    """
    One SQLite file of a bag: its topics, message timestamps and payload reads.

    The connection is opened read-only and shared by all threads, guarded by a
    lock, since rqt_bag reads payloads of different topics in parallel.
    """

    def __init__(self, path: Path):
        self.path: Path = path
        self.topic_names: dict[int, str] = {}
        self._lock = threading.Lock()
        self._closed: bool = False
        self._connection: sqlite3.Connection = self._open()

    def _open(self) -> sqlite3.Connection:
        """
        Return a connection that can read the database and cannot write to it.

        Connecting is not enough to know that the database can be read: a
        database left in WAL mode, which is what the resilient storage preset
        of rosbag2 writes, connects read-only happily and only fails on the
        first read, when it cannot open the shared memory file of its
        write-ahead log.

        :raises SqliteIndexError: if the file is not a database
        :raises BagNotSupported: if the database can only be read by writing to it
        """
        uri = self.path.absolute().as_uri()
        try:
            # mode=ro never creates or recovers anything, so a missing or
            # unreadable file fails here instead of modifying the bag.
            connection = sqlite3.connect(
                f'{uri}?mode=ro', uri=True, check_same_thread=False)
        except sqlite3.Error as e:
            raise SqliteIndexError(f'{self.path}: cannot open database: {e}') from e
        try:
            connection.execute(_SELECT_SCHEMA).fetchone()
        except sqlite3.Error as e:
            connection.close()
            reason = f'{self.path}: cannot be read: {e}'
            if self._is_wal():
                reason += (
                    f'. {self.path.name} keeps a write-ahead log, which SQLite can only '
                    'read when the shared memory file next to it can be read or created: '
                    'keep the files of the log with the bag, and its folder writable')
            raise BagNotSupported(reason) from e
        return connection

    def _is_wal(self) -> bool:
        """Whether the file announces a database that keeps a write-ahead log."""
        try:
            with self.path.open('rb') as file:
                file.seek(_HEADER_LOG_VERSION)
                return file.read(2) == _WAL_LOG_VERSION
        except OSError:
            return False

    @override
    def close(self) -> None:
        with self._lock:
            if not self._closed:
                self._closed = True
                try:
                    self._connection.close()
                except sqlite3.Error:
                    pass

    def _query(self, statement: str, parameters=()) -> list:
        with self._lock:
            if self._closed:
                raise SqliteIndexError(f'{self.path}: index is closed')
            try:
                return self._connection.execute(statement, parameters).fetchall()
            except sqlite3.Error as e:
                raise SqliteIndexError(f'{self.path}: {e}') from e

    def _messages_per_batch(self) -> int:
        """
        Return how many messages a batch holds at most.

        SQLite refuses to build a value longer than ``SQLITE_LIMIT_LENGTH``.
        A bag needs more than 31 million messages of one file and one topic to run
        into that with the default limit, but we rather ask for the limit than assume
        (see :func:`_length_limit` for what is assumed when it cannot be asked).
        """
        length_limit = _length_limit(self._connection)
        return max(1, min(_MAX_MESSAGES_PER_BATCH,
                          length_limit // (_LENGTH_FACTOR * _PACKED_DIGITS)))

    def _packed_messages(
        self,
        progress_cb: Callable[[int], None] | None = None,
    ) -> list[tuple[int, int, str]]:
        """
        Return the packed message index of every topic of this file.

        :param progress_cb: callback to report the progress of this file to
        :return: the id, the number of messages and the packed message index of
            every topic that holds a message in this file
        :raises SqliteIndexError: if the packed index cannot be read
        """
        batch = self._messages_per_batch()
        # the rowids of a bag are never reused, so the largest one is an upper
        # bound of the number of messages of the file, and no batch is skipped
        last_rowid = self._query(_SELECT_MAX_ROWID)[0][0] or 0
        ranges = range(1, last_rowid + 1, batch)
        if len(ranges) > 1:
            _logger.debug(f'Reading the message index of {self.path} in '
                          f'{len(ranges)} batches of at most {batch} messages')
        counts: dict[int, int] = {}
        packed: dict[int, list[str]] = {}
        for done, first_rowid in enumerate(ranges, start=1):
            for topic_id, count, part in self._query(
                    _SELECT_MESSAGES, (first_rowid, first_rowid + batch)):
                counts[topic_id] = counts.get(topic_id, 0) + count
                packed.setdefault(topic_id, []).append(part)
            if progress_cb is not None:
                progress_cb(done * 100 // len(ranges))
        return [(topic_id, counts[topic_id], ''.join(packed[topic_id]))
                for topic_id in counts]

    @override
    def parse_message_indexes(
        self,
        file_index: int,
        progress_cb: Callable[[int], None] | None = None,
    ) -> dict[str, MessageIndexArrayData]:
        """
        Read the timestamp and the row id of every message of this file, per topic.

        :param file_index: index of this file in the bag, packed into the high
            bits of the returned locations
        :param progress_cb: callback to report the progress of this file to
        :return: the timestamps, locations (the file of the message) and row ids
            of all messages of the file, per topic, in the order the messages
            appear in the file
        :raises SqliteIndexError: if the file holds no valid message index
        """
        for topic_id, name in self._query(_SELECT_TOPICS):
            self.topic_names[topic_id] = name
        if not self.topic_names:
            raise SqliteIndexError(f'{self.path}: no topics table to index')

        indexes: dict[str, MessageIndexArrayData] = {}
        for topic_id, count, packed in self._packed_messages(progress_cb):
            topic = self.topic_names.get(topic_id)
            if topic is None:
                raise SqliteIndexError(
                    f'{self.path}: {count} messages belong to unknown topic {topic_id}')
            if packed is None or len(packed) != count * _PACKED_DIGITS:
                raise SqliteIndexError(
                    f'{self.path}: message index of topic {topic_id} is incomplete')
            pairs = array_from_bytes(bytes.fromhex(packed))
            if _SWAP_BYTES:
                pairs.byteswap()
            # one location per message, all of them in this file, and no place
            # within the file but the row id, which is the offset
            indexes[topic] = (
                pairs[0::2], array_from_bytes(_PACK_I64(file_index << LOCATION_BITS) * count),
                pairs[1::2])
        return indexes

    @override
    def read_message(self, location: int, offset: int) -> bytes:
        """
        Return the serialized payload of a message of this file.

        :param location: unused, a row id addresses a message of a database on
            its own, so the place within the file carries no information
        :param offset: the row id of the message
        """
        rows = self._query(_SELECT_MESSAGE, (offset,))
        if not rows or not rows[0] or rows[0][0] is None:
            raise SqliteIndexError(f'{self.path}: message {offset} not found')
        data = bytes(rows[0][0])
        return data


class SQLiteIndex(ArrayBackedIndex[_SqliteFile]):
    """
    Combined message index of all SQLite files of one bag, keyed by topic.

    For every topic it keeps three parallel arrays: message timestamps,
    per-message file references, and the row id of the message in its file.
    Positions used by the :class:`~rqt_bag.bag_index.BagIndex` queries are
    indices into those arrays.
    """

    @override
    def _open_file(self, path: Path) -> _SqliteFile:
        return _SqliteFile(path)

    @staticmethod
    @override
    def _get_relevant_paths(bag_metadata: BagMetadata) -> list[str]:
        """Return a list of paths to SQLite files in the bag."""
        return [path for path in bag_metadata.relative_file_paths if path.endswith('.db3')]

    @staticmethod
    @override
    def is_bag_supported(bag_path: Path, bag_metadata: BagMetadata) -> bool:
        if bag_metadata.storage_identifier.lower() != 'sqlite3':
            return False
        return len(SQLiteIndex._get_relevant_paths(bag_metadata)) > 0


class SQLiteIndexPlugin(BagIndexPlugin):
    """Plugin for indexing SQLite files."""

    @override
    def get_plugin_class(self) -> type[BagIndex]:
        return SQLiteIndex
