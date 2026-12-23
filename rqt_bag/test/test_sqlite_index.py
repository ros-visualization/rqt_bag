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

import gc
import os
from pathlib import Path
import shutil
import sqlite3
import subprocess
import sys

import pytest
from rclpy.serialization import serialize_message
from rclpy.time import Time

import rosbag2_py

from rqt_bag.bag_index import BagNotSupported
from rqt_bag.mcap_index import McapIndex
from rqt_bag.rosbag2 import Rosbag2
from rqt_bag.sqlite_index import (
    _LENGTH_FACTOR, _MAX_MESSAGES_PER_BATCH, _PACKED_DIGITS, _SqliteFile, SQLiteIndex)
from std_msgs.msg import String

TOPIC_A = '/alpha'
TOPIC_B = '/beta'
BASE_TIME_NS = 1_700_000_000_000_000_000  # 2023-11-14T22:13:20Z
STEP_NS = 1_000_000_000


def write_bag(path, messages, compression_options=None, storage_config=None):
    """Write a bag of (topic, String data, timestamp) tuples, return its path."""
    writer = (rosbag2_py.SequentialCompressionWriter(compression_options)
              if compression_options else rosbag2_py.SequentialWriter())
    storage_options = rosbag2_py.StorageOptions(uri=path, storage_id='sqlite3')
    if storage_config is not None:
        config_path = f'{path}_storage_config.yaml'
        with open(config_path, 'w') as config_file:
            for key, value in storage_config.items():
                config_file.write(f'{key}: {value}\n')
        storage_options.storage_config_uri = config_path
    writer.open(storage_options, rosbag2_py.ConverterOptions())
    topics = {topic for topic, _, _ in messages}
    for topic in topics:
        writer.create_topic(rosbag2_py.TopicMetadata(
            id=0, name=topic, type='std_msgs/msg/String', serialization_format='cdr'))
    for topic, data, timestamp in messages:
        msg = String()
        msg.data = data
        writer.write(topic, serialize_message(msg), timestamp)
    del writer
    gc.collect()
    return path


def make_messages():
    """Interleave two topics; include out-of-order timestamps within a topic."""
    messages = []
    for i in range(30):
        messages.append((TOPIC_A, f'alpha {i}', BASE_TIME_NS + i * STEP_NS))
        messages.append((TOPIC_B, f'beta {i}',
                         BASE_TIME_NS + (2 * i + 1) * STEP_NS + STEP_NS // 2))
    # Written last, but sorts into the middle of topic B: message index
    # entries are not guaranteed to arrive in timestamp order.
    messages.append((TOPIC_B, 'beta early', BASE_TIME_NS + 20 * STEP_NS + STEP_NS // 4))
    return messages


MESSAGES = make_messages()


@pytest.fixture
def plain_bag(tmp_path):
    return write_bag(str(tmp_path / 'plain'), MESSAGES)


@pytest.fixture
def message_compressed_bag(tmp_path):
    return write_bag(
        str(tmp_path / 'message_compressed'), MESSAGES,
        rosbag2_py.CompressionOptions(
            compression_format='zstd', compression_mode=rosbag2_py.CompressionMode.MESSAGE))


def expected_messages():
    """Return the expected sorted (timestamp, serialized data) per topic."""
    expected = {TOPIC_A: [], TOPIC_B: []}
    for topic, data, timestamp in MESSAGES:
        msg = String()
        msg.data = data
        expected[topic].append((timestamp, serialize_message(msg)))
    for topic in expected:
        expected[topic].sort()
    return expected


def sqlite_index(bag_dir: str):
    # the bag is opened without index plugins, the index is built explicitly below
    bag = Rosbag2(bag_dir, index_plugin_classes=[])
    return SQLiteIndex(Path(bag_dir), bag.metadata, bag.reader), bag


@pytest.mark.parametrize('bag_fixture', ['plain_bag', 'message_compressed_bag'])
def test_index_timestamps_and_payloads(bag_fixture, request):
    bag_dir = request.getfixturevalue(bag_fixture)
    index, _ = sqlite_index(bag_dir)
    expected = expected_messages()
    for topic, expected_entries in expected.items():
        stamps = index.timestamps(topic)
        assert list(stamps) == [ts for ts, _ in expected_entries]
        for (expected_ts, expected_data) in expected_entries:
            entry = index.timestamp_at_or_before(topic, expected_ts)
            assert entry is not None
            ts = entry
            assert ts == expected_ts
        # Reading through entry_after must produce the same payloads
        last_ts = None
        for (expected_ts, expected_data) in expected_entries:
            if last_ts is None:
                hit = index.timestamp_after(topic, expected_ts - 1)
            else:
                hit = index.timestamp_after(topic, last_ts)
            assert hit is not None
            ts = hit
            assert ts == expected_ts
            last_ts = ts
        assert last_ts is not None
        assert index.timestamp_after(topic, last_ts) is None


def test_index_boundaries(plain_bag):
    index, _ = sqlite_index(plain_bag)
    first_ts = index.timestamps(TOPIC_A)[0]
    last_ts = index.timestamps(TOPIC_A)[-1]
    assert index.timestamp_at_or_before(TOPIC_A, first_ts - 1) is None
    assert index.timestamp_at_or_before(TOPIC_A, first_ts) == first_ts
    # A stamp between two messages resolves to the earlier one
    assert index.timestamp_at_or_before(TOPIC_A, first_ts + STEP_NS // 2) == first_ts
    assert index.timestamp_at_or_before(TOPIC_A, last_ts + 10) == last_ts
    assert index.timestamp_after(TOPIC_A, last_ts) is None
    assert 'not_a_topic' not in index
    assert list(index.timestamps_in_range(TOPIC_A, first_ts, first_ts + STEP_NS)) == \
        [first_ts, first_ts + STEP_NS]


def test_index_multiple_files(plain_bag, tmp_path):
    """The index merges the topics of several files sorted by timestamp."""
    bag = Rosbag2(plain_bag, index_plugin_classes=[])
    second_dir = str(tmp_path / 'second')
    write_bag(second_dir, [(TOPIC_A, 'later', BASE_TIME_NS + 100 * STEP_NS)])
    bag2 = Rosbag2(second_dir, index_plugin_classes=[])
    bag.metadata.relative_file_paths += [
        os.path.join(second_dir, p) for p in bag2.metadata.relative_file_paths]
    index = SQLiteIndex(Path(plain_bag), bag.metadata, bag.reader)
    stamps = list(index.timestamps(TOPIC_A))
    assert stamps == sorted(stamps)
    assert stamps[-1] == BASE_TIME_NS + 100 * STEP_NS
    entry = index.timestamp_at_or_before(TOPIC_A, BASE_TIME_NS + 100 * STEP_NS)
    assert entry is not None
    ts = entry
    assert ts == BASE_TIME_NS + 100 * STEP_NS


def test_index_progress(plain_bag, tmp_path):
    bag = Rosbag2(plain_bag, index_plugin_classes=[])
    second_dir = str(tmp_path / 'second')
    write_bag(second_dir, [(TOPIC_A, 'later', BASE_TIME_NS + 100 * STEP_NS)])
    bag2 = Rosbag2(second_dir, index_plugin_classes=[])
    bag.metadata.relative_file_paths += [
        os.path.join(second_dir, p) for p in bag2.metadata.relative_file_paths]
    progress = []
    index = SQLiteIndex(Path(plain_bag), bag.metadata, bag.reader,
                        progress_cb=progress.append)
    index.close()
    assert progress == [0, 50, 100]


def test_index_without_numpy(plain_bag, monkeypatch):
    """Without numpy the entries are sorted by the plain Python code path."""
    monkeypatch.setattr('rqt_bag.bag_index._load_numpy', lambda: None)
    index, _ = sqlite_index(plain_bag)
    for topic, expected_entries in expected_messages().items():
        stamps = index.timestamps(topic)
        assert list(stamps) == [ts for ts, _ in expected_entries]
        assert list(stamps) == sorted(stamps)


def test_index_reports_truncated_messages(plain_bag, monkeypatch):
    """A packed message index that holds fewer messages than it announces is refused."""
    monkeypatch.setattr(
        'rqt_bag.sqlite_index._SELECT_MESSAGES',
        'SELECT topic_id, COUNT(*), substr(group_concat('
        "printf('%016x%016x', timestamp, ROWID), ''), 5) "
        'FROM messages GROUP BY topic_id')
    with pytest.raises(BagNotSupported):
        sqlite_index(plain_bag)


def test_index_reports_unknown_topic(plain_bag, tmp_path):
    """Messages of a topic that the topics table does not know are refused."""
    broken_dir = tmp_path / 'broken'
    shutil.copytree(plain_bag, broken_dir)
    connection = sqlite3.connect(next(broken_dir.glob('*.db3')))
    connection.execute('UPDATE messages SET topic_id = 4242 WHERE ROWID = 1')
    connection.commit()
    connection.close()
    with pytest.raises(BagNotSupported):
        sqlite_index(str(broken_dir))


def _lower_string_limit(monkeypatch, length):
    """
    Make the indexer believe SQLite refuses values longer than the given number of bytes.

    That limit is what a topic of more than 31 million messages runs into when
    SQLite concatenates its packed message index, so lowering it asks the same
    code path of a small bag. The limit is lowered where it is queried rather
    than through Connection.setlimit, which only exists since Python 3.11:
    batching works the same way however the limit gets there.
    """
    monkeypatch.setattr('rqt_bag.sqlite_index._length_limit', lambda _connection: length)


@pytest.mark.parametrize('length, expected', [
    (1_000_000_000, 3_906_250),  # the default limit of SQLite
    (_PACKED_DIGITS * 8 * 4, 4),
    (_PACKED_DIGITS * 8, 1),
    (_PACKED_DIGITS, 1),
])
def test_the_batch_size_follows_the_string_limit(plain_bag, monkeypatch, length, expected):
    """Messages are read in as big batches as this SQLite allows, and never bigger."""
    _lower_string_limit(monkeypatch, length)
    index_file = _SqliteFile(next(Path(plain_bag).glob('*.db3')))
    try:
        assert index_file._messages_per_batch() == expected
    finally:
        index_file.close()


@pytest.mark.skipif(
    not hasattr(sqlite3.Connection, 'getlimit'),
    reason='Connection.getlimit only exists since Python 3.11')
def test_the_batch_size_follows_the_actual_string_limit(plain_bag):
    """The indexer trusts the limit the database reports as its own."""
    index_file = _SqliteFile(next(Path(plain_bag).glob('*.db3')))
    try:
        reported = index_file._connection.getlimit(sqlite3.SQLITE_LIMIT_LENGTH)
        expected = max(1, min(_MAX_MESSAGES_PER_BATCH,
                              reported // (_LENGTH_FACTOR * _PACKED_DIGITS)))
        assert index_file._messages_per_batch() == expected
    finally:
        index_file.close()


def test_a_topic_too_long_for_one_value_is_indexed_in_batches(plain_bag, monkeypatch):
    """The batches of a message index are put back into one index of the bag."""
    _lower_string_limit(monkeypatch, _PACKED_DIGITS * 8 * 3)  # batches of 3 messages
    index, _ = sqlite_index(plain_bag)
    for topic, expected_entries in expected_messages().items():
        stamps = index.timestamps(topic)
        assert list(stamps) == [ts for ts, _ in expected_entries]
        assert list(stamps) == sorted(stamps)
        for expected_ts, expected_data in expected_entries:
            assert index.message_at(topic, expected_ts) == expected_data


def test_batches_report_the_progress_of_the_file(plain_bag, monkeypatch):
    """A file that is read in batches reports how far it got in between them."""
    _lower_string_limit(monkeypatch, _PACKED_DIGITS * 8 * 3)  # batches of 3 messages
    bag = Rosbag2(plain_bag, index_plugin_classes=[])
    progress = []
    SQLiteIndex(Path(plain_bag), bag.metadata, bag.reader, progress_cb=progress.append).close()
    assert progress[0] == 0
    assert progress[-1] == 100
    assert progress == sorted(progress)
    assert len(progress) > 3


def test_rowids_that_are_not_used_are_skipped(plain_bag, tmp_path, monkeypatch):
    """Messages behind a hole in the rowids of a file are indexed too."""
    gapped_dir = tmp_path / 'gapped'
    shutil.copytree(plain_bag, gapped_dir)
    connection = sqlite3.connect(next(gapped_dir.glob('*.db3')))
    connection.execute('UPDATE messages SET id = id + 100 WHERE id > 30')
    connection.commit()
    connection.close()
    _lower_string_limit(monkeypatch, _PACKED_DIGITS * 8 * 3)  # batches of 3 rowids
    index, _ = sqlite_index(str(gapped_dir))
    for topic, expected_entries in expected_messages().items():
        stamps = index.timestamps(topic)
        assert list(stamps) == [ts for ts, _ in expected_entries]
        for expected_ts, expected_data in expected_entries:
            assert index.message_at(topic, expected_ts) == expected_data


# Number of messages of the wal_bag fixture that only the log holds.
WAL_ROWS = 7

# Rewrites a bag in WAL mode and exits without closing the connection, which is
# what a recorder that was killed leaves behind.
_WAL_CHILD = r"""
import os
import sqlite3
import sys

path, rows, payload = sys.argv[1], int(sys.argv[2]), bytes.fromhex(sys.argv[3])
connection = sqlite3.connect(path)
connection.execute('PRAGMA journal_mode=WAL')
connection.execute('PRAGMA synchronous=NORMAL')
topic_id, newest = connection.execute(
    'SELECT topic_id, MAX(timestamp) FROM messages').fetchone()
connection.executemany('INSERT INTO messages(timestamp, topic_id, data) VALUES (?, ?, ?)',
                       [(newest + (index + 1) * 1_000_000_000, topic_id, payload)
                        for index in range(rows)])
connection.commit()
os._exit(0)
"""


@pytest.fixture
def wal_bag(plain_bag, tmp_path):
    """
    Copy of a bag whose database is in WAL mode with an uncheckpointed log.

    rosbag2 writes that state with its resilient storage preset, and it is what
    a killed recorder leaves behind: the newest messages of the bag are only in
    the .db3-wal file next to the database, not in the database.
    """
    directory = tmp_path / 'wal'
    shutil.copytree(plain_bag, directory)
    message = String()
    message.data = 'only in the log'
    subprocess.run(
        [sys.executable, '-c', _WAL_CHILD, str(next(directory.glob('*.db3'))),
         str(WAL_ROWS), bytes(serialize_message(message)).hex()],
        check=True)
    return directory


def _bag_files(directory):
    """
    Return the content of the files the bag is made of.

    The -shm file a database in WAL mode has next to it is SQLite's scratch
    space, which even a read-only connection may write to, so it is left out:
    only the database and its log say whether the bag was changed.
    """
    return {path.name: path.read_bytes() for path in sorted(directory.glob('*.db3*'))
            if not path.name.endswith('-shm')}


def test_a_bag_left_in_wal_mode_is_indexed(plain_bag, wal_bag):
    """
    The messages an uncheckpointed write-ahead log holds are indexed.

    The bag has to be left exactly as it was: a read-write connection can
    checkpoint the log into the database, which rewrites the bag and removes the
    files of the log, and no reader of the copied bag is left open here, so that
    such a connection would be the last one to the bag.  The metadata of the bag
    it was copied from is the metadata of the copy, down to the file it holds.
    """
    before = _bag_files(wal_bag)
    index = SQLiteIndex(wal_bag, Rosbag2(plain_bag, index_plugin_classes=[]).metadata, None)

    connection = sqlite3.connect(f'{next(wal_bag.glob("*.db3")).as_uri()}?mode=ro', uri=True)
    topics = connection.execute('SELECT id, name FROM topics').fetchall()
    expected = {
        topic: connection.execute(
            'SELECT timestamp, data FROM messages WHERE topic_id = ?'
            ' ORDER BY timestamp, ROWID', (topic_id,)).fetchall()
        for topic_id, topic in topics}
    connection.close()

    # the messages of the log are part of the bag, and of its index
    assert sum(len(rows) for rows in expected.values()) == len(MESSAGES) + WAL_ROWS
    for topic, rows in expected.items():
        assert list(index.timestamps(topic)) == [timestamp for timestamp, _ in rows]
        for timestamp, data in rows:
            assert index.message_at(topic, timestamp) == bytes(data)

    index.close()
    assert _bag_files(wal_bag) == before


@pytest.mark.skipif(
    os.name == 'nt',
    reason='needs folder permissions Windows does not have: chmod() there only sets the '
           'read-only flag, which does not stop SQLite from creating the shared memory file')
def test_a_bag_that_cannot_read_its_log_is_declined(wal_bag, tmp_path):
    """
    A bag whose write-ahead log cannot be read is declined with a reason.

    It is not mistaken for a bag with a broken message index, and the storage
    plugin reads it instead. Connecting read-only succeeds for such a bag, and
    SQLite only refuses the first read, because reading the log needs the shared
    memory file next to it, which is deleted here and cannot be created again.
    A bag of another folder is used, because a bag this process has open shares
    its log with the connections of the process.

    The folder of the copy is made unwritable to keep that file from being
    created, which only POSIX permissions do: on Windows the read-only flag of a
    folder does not stop files from being created in it, and making the file
    unreadable instead is not enough either, because SQLite then reads the bag
    through whatever the old shared memory file says, or without the log.
    """
    locked_dir = tmp_path / 'locked'
    shutil.copytree(wal_bag, locked_dir)
    database = next(locked_dir.glob('*.db3'))
    Path(f'{database}-shm').unlink()
    locked_dir.chmod(0o555)
    try:
        connection = sqlite3.connect(f'{database.as_uri()}?mode=ro', uri=True)
        try:
            with pytest.raises(sqlite3.Error):
                connection.execute('SELECT COUNT(*) FROM messages').fetchall()
        finally:
            connection.close()

        bag = Rosbag2(str(wal_bag), index_plugin_classes=[])
        bag.metadata.relative_file_paths = [database.name]
        with pytest.raises(BagNotSupported) as declined:
            SQLiteIndex(locked_dir, bag.metadata, bag.reader)
    finally:
        locked_dir.chmod(0o755)

    reason = str(declined.value)
    assert 'cannot be read' in reason
    assert 'write-ahead log' in reason
    assert _bag_files(locked_dir) == _bag_files(wal_bag)


@pytest.mark.parametrize('bag_fixture', ['plain_bag', 'message_compressed_bag'])
def test_rosbag2_get_entry_matches_plugin(bag_fixture, request):
    bag_dir = request.getfixturevalue(bag_fixture)
    bag = Rosbag2(bag_dir, index_plugin_classes=[SQLiteIndex])
    assert isinstance(bag._get_index(), SQLiteIndex)
    expected = expected_messages()
    expected_data = {}
    for topic, data, timestamp in MESSAGES:
        expected_data[timestamp] = data
    for topic, expected_entries in expected.items():
        for probe in [0, len(expected_entries) // 2, len(expected_entries) - 1]:
            probe_ts = expected_entries[probe][0]
            entry = bag.get_entry(Time(nanoseconds=probe_ts), topic)
            assert entry is not None
            assert entry.timestamp == probe_ts
            assert entry.data == expected_entries[probe][1]
            msg, _ = bag.deserialize_entry(entry)
            assert msg.data == expected_data[probe_ts]


@pytest.mark.parametrize('bag_fixture', ['plain_bag', 'message_compressed_bag'])
def test_entries_timestamps_in_range_matches_generator(bag_fixture, request):
    bag_dir = request.getfixturevalue(bag_fixture)
    bag = Rosbag2(bag_dir, index_plugin_classes=[SQLiteIndex])
    assert isinstance(bag._get_index(), SQLiteIndex)
    start = Time(nanoseconds=BASE_TIME_NS)
    end = Time(nanoseconds=BASE_TIME_NS + 10 * STEP_NS)
    fast = bag.entries_timestamps_in_range(start, end, [TOPIC_A, TOPIC_B])
    assert fast is not None
    slow = {}
    for entry in bag.entries_in_range_generator(start, end, [TOPIC_A, TOPIC_B]):
        slow.setdefault(entry.topic, []).append(entry.timestamp)
    assert {t: list(s) for t, s in fast.items()} == slow


def test_other_storage_gets_its_own_index(tmp_path, monkeypatch):
    """An MCAP bag is indexed by the MCAP backend, not by the SQLite3 one."""
    bag_dir = str(tmp_path / 'mcap')
    messages = [message for message in MESSAGES if message[0] == TOPIC_A][:3]
    writer = rosbag2_py.SequentialWriter()
    writer.open(rosbag2_py.StorageOptions(uri=bag_dir, storage_id='mcap'),
                rosbag2_py.ConverterOptions())
    writer.create_topic(rosbag2_py.TopicMetadata(
        id=0, name=TOPIC_A, type='std_msgs/msg/String', serialization_format='cdr'))
    for topic, data, timestamp in messages:
        msg = String()
        msg.data = data
        writer.write(topic, serialize_message(msg), timestamp)
    del writer
    gc.collect()

    bag = Rosbag2(bag_dir, index_plugin_classes=[SQLiteIndex, McapIndex])
    assert bag.metadata.storage_identifier == 'mcap'
    assert isinstance(bag._get_index(), McapIndex)
