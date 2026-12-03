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
"""

from array import array
from pathlib import Path
import sqlite3
import threading
from typing import override, Sequence

from rosbag2_py import BagMetadata
from rqt_bag.bag_index import BagIndex, BagIndexError, BagIndexPlugin, BagReader

_SELECT_TOPICS = 'SELECT id, name FROM topics'
# The timestamp column is indexed, so this walks the index and never reads a
# payload; messages of one topic come out sorted.
_SELECT_MESSAGES = 'SELECT topic_id, timestamp, ROWID FROM messages ORDER BY timestamp'
_SELECT_MESSAGE = 'SELECT data FROM messages WHERE ROWID = ?'


class SqliteIndexError(BagIndexError):
    """Raised when a file is not a rosbag2 SQLite3 bag this module can index."""


class _SqliteFile:
    """
    One SQLite file of a bag: its topics, message timestamps and payload reads.

    The connection is opened read-only and shared by all threads, guarded by a
    lock, since rqt_bag reads payloads of different topics in parallel.
    """

    def __init__(self, path: Path):
        self.path: Path = path
        self.topic_names: dict[int, str] = {}
        self.entries: dict[str, list[tuple[int, int]]] = {}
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
                return sqlite3.connect(uri, uri=True, check_same_thread=False)
            except sqlite3.Error as e:
                raise SqliteIndexError(f'{self.path}: cannot open database: {e}') from e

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

    def parse_message_indexes(self):
        """Read the topic list and the timestamps of every message of this file."""
        for topic_id, name in self._query(_SELECT_TOPICS):
            self.topic_names[topic_id] = name
        if not self.topic_names:
            raise SqliteIndexError(f'{self.path}: no topics table to index')
        for topic_id, timestamp, rowid in self._query(_SELECT_MESSAGES):
            name = self.topic_names.get(topic_id)
            if name is None:
                raise SqliteIndexError(
                    f'{self.path}: message with timestamp {timestamp} belongs to '
                    f'unknown topic {topic_id}')
            self.entries.setdefault(name, []).append((timestamp, rowid))

    def read_message(self, rowid: int):
        """Return the serialized payload of the message with the given row id."""
        rows = self._query(_SELECT_MESSAGE, (rowid,))
        if not rows or rows[0][0] is None:
            raise SqliteIndexError(f'{self.path}: message {rowid} not found')
        return bytes(rows[0][0])


class SQLiteIndex(BagIndex):
    """
    Combined message index of all SQLite files of one bag, keyed by topic.

    For every topic it keeps three parallel arrays: message timestamps,
    per-message file references, and the row id of the message in its file.
    Positions used by the :class:`~rqt_bag.bag_index.BagIndex` queries are
    indices into those arrays.
    """

    def __init__(self, bag_path: Path | str, bag_metadata: BagMetadata, bag_reader: BagReader):
        super().__init__(bag_path, bag_metadata, bag_reader)

        # parent init raises BagNotSupported if not an SQLite bag, so we know paths is not empty
        paths = [self._bag_path.joinpath(path) for path in self._get_relevant_paths(bag_metadata)]
        files = [_SqliteFile(path) for path in paths]
        try:
            for f in files:
                f.parse_message_indexes()
        except Exception:
            for f in files:
                f.close()
            raise

        self.files: list[_SqliteFile] = files
        self._stamps: dict[str, array[int]] = {}
        self._which: dict[str, array[int]] = {}
        self._rowids: dict[str, array[int]] = {}
        for topic in sorted({name for f in files for name in f.entries}):
            entries: list[tuple[int, int, int]] = []
            for file_index, f in enumerate(files):
                for timestamp, rowid in f.entries.get(topic, ()):
                    entries.append((timestamp, file_index, rowid))
            # Sort by timestamp, then by file and row id, so that a message is
            # found in the same order the storage plugin reader would return it.
            entries.sort()
            self._stamps[topic] = array('q', [e[0] for e in entries])
            self._which[topic] = array('i', [e[1] for e in entries])
            self._rowids[topic] = array('q', [e[2] for e in entries])

    @staticmethod
    def _get_relevant_paths(bag_metadata: BagMetadata) -> list[Path]:
        """Return a list of paths to SQLite files in the bag."""
        return [Path(path) for path in bag_metadata.relative_file_paths if path.endswith('.db3')]

    @staticmethod
    @override
    def is_bag_supported(bag_path: Path, bag_metadata: BagMetadata) -> bool:
        if bag_metadata.storage_identifier.lower() != 'sqlite3':
            return False
        return len(SQLiteIndex._get_relevant_paths(bag_metadata)) > 0

    @override
    def close(self) -> None:
        for f in self.files:
            f.close()

    @override
    def topics(self) -> list[str]:
        """Return the topics that hold at least one message in the indexed files."""
        return list(self._stamps.keys())

    @override
    def _timestamps(self, topic) -> Sequence[int]:
        return self._stamps.get(topic, ())

    @override
    def _message_at(self, topic: str, position: int) -> bytes:
        file_index = self._which[topic][position]
        return self.files[file_index].read_message(self._rowids[topic][position])


class SQLiteIndexPlugin(BagIndexPlugin):
    """Plugin for indexing SQLite files."""

    def get_plugin_class(self) -> type[BagIndex]:
        return SQLiteIndex
