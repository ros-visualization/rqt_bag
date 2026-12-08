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
"""

from pathlib import Path
import sqlite3
import struct
import sys
import threading
from typing import Callable, override

from rosbag2_py import BagMetadata

from rqt_bag.bag_index import (
    array_from_bytes, ArrayBackedIndex, ArrayBackedIndexFile, BagIndex, BagIndexError,
    BagIndexPlugin, LOCATION_BITS, MessageIndexArrayData)

_SELECT_TOPICS = 'SELECT id, name FROM topics'
# The timestamp and row id of every message of a topic, which printf() writes as
# 16 hexadecimal digits per integer and group_concat() collects into one string.
_PACKED_MESSAGES = "printf('%016x%016x', timestamp, ROWID)"
_SELECT_MESSAGES = ('SELECT topic_id, COUNT(*), group_concat(' + _PACKED_MESSAGES +
                    ", '') FROM messages GROUP BY topic_id")
_SELECT_MESSAGE = 'SELECT data FROM messages WHERE ROWID = ?'
# hexadecimal characters of one packed message: the timestamp and the row id
_PACKED_DIGITS = 32
# printf() writes numbers as big-endian, while the
# arrays of the index hold integers in the byte order of the machine
_SWAP_BYTES = sys.byteorder == 'little'
_PACK_I64: Callable[[int], bytes] = struct.Struct('@q').pack


class SqliteIndexError(BagIndexError):
    """Raised when a file is not a rosbag2 SQLite3 bag this module can index."""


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
        uri = self.path.absolute().as_uri()
        try:
            # mode=ro never creates or recovers anything, so an unfinished
            # write or a missing file fails here instead of modifying the bag.
            return sqlite3.connect(f'{uri}?mode=ro', uri=True, check_same_thread=False)
        except sqlite3.Error:
            # A database left in WAL mode needs to touch its WAL index to be
            # read, which read-only refuses. Retry normally: this module only
            # ever runs SELECT statements.
            try:
                return sqlite3.connect(f'{uri}?mode=rw', uri=True, check_same_thread=False)
            except sqlite3.Error as e:
                raise SqliteIndexError(f'{self.path}: cannot open database: {e}') from e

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
        :param progress_cb: unused, SQLite answers the query in one go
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
        for topic_id, count, packed in self._query(_SELECT_MESSAGES):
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
