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
Tests for the generic message index and its storage backends.

The properties worth testing are the ones the generic interface promises:

* every backend answers a query the same way, so backends are swappable,
* the answers are what the storage plugin reader would have returned,
* a timestamp query never reads a message payload, which is the whole point
  of having an index.
"""

import gc
import os
from pathlib import Path
from typing import Generator, override

import pytest

from rclpy.serialization import serialize_message
from rclpy.time import Time

import rosbag2_py
from rosbag2_py import BagMetadata

from rqt_bag.bag_index import BagIndex, BagReader, IndexStats
from rqt_bag.rosbag2 import Rosbag2
from std_msgs.msg import String

TOPIC_A = '/alpha'
TOPIC_B = '/beta'
BASE_TIME_NS = 1_700_000_000_000_000_000
STEP_NS = 1_000_000_000

MESSAGES = []
for _i in range(6):
    MESSAGES.append((TOPIC_A, f'a{_i}', BASE_TIME_NS + _i * STEP_NS))
    MESSAGES.append((TOPIC_B, f'b{_i}', BASE_TIME_NS + _i * STEP_NS + STEP_NS // 2))

PROBE_STAMPS = [
    0,
    BASE_TIME_NS - 1,
    BASE_TIME_NS,
    BASE_TIME_NS + STEP_NS // 2,
    BASE_TIME_NS + STEP_NS - 1,
    BASE_TIME_NS + 3 * STEP_NS + STEP_NS // 4,
    BASE_TIME_NS + 5 * STEP_NS,
    BASE_TIME_NS + 5 * STEP_NS + STEP_NS // 2,
    BASE_TIME_NS + 10 * STEP_NS,
]


class DictIndex(BagIndex):
    """A minimal backend written as any third party would write one."""

    def __init__(self, bag_path: Path, bag_metadata: BagMetadata, bag_reader: BagReader):
        super().__init__(bag_path, bag_metadata, bag_reader)
        self.messages = {}
        index_path = bag_path.joinpath('index.dict')
        if index_path.exists():
            with open(index_path) as f:
                for line in f:
                    topic, timestamp = line.rstrip('\n').split('\t')
                    self.messages.setdefault(topic, []).append(int(timestamp))

    @staticmethod
    @override
    def is_bag_supported(bag_path: Path, bag_metadata: BagMetadata) -> bool:
        return bag_path.joinpath('index.dict').exists()

    def topics(self):
        return sorted(self.messages)

    def _timestamps(self, topic):
        return list(self.messages.get(topic, ()))


_index_plugin_classes = [DictIndex]


def payload_of(data):
    msg = String()
    msg.data = data
    return serialize_message(msg)


def expected_messages(messages=MESSAGES):
    """Return the messages of a bag as a map of topic to sorted timestamps."""
    expected = {}
    for topic, _, timestamp in messages:
        expected.setdefault(topic, []).append(timestamp)
    for entries in expected.values():
        entries.sort()
    return expected


def expected_stamp_at_or_before(stamps: list[int], probe: int) -> int | None:
    earlier = [stamp for stamp in stamps if stamp <= probe]
    return earlier[-1] if earlier else None


def expected_stamp_after(stamps: list[int], probe: int) -> int | None:
    later = [stamp for stamp in stamps if stamp > probe]
    return later[0] if later else None


def write_bag(path: str, storage_id: str, messages=MESSAGES) -> Path:
    """Write a bag of (topic, String data, timestamp) tuples, return its path."""
    writer = rosbag2_py.SequentialWriter()
    writer.open(rosbag2_py.StorageOptions(uri=path, storage_id=storage_id),
                rosbag2_py.ConverterOptions())
    for topic in sorted({topic for topic, _, _ in messages}):
        writer.create_topic(rosbag2_py.TopicMetadata(
            id=0, name=topic, type='std_msgs/msg/String', serialization_format='cdr'))
    with open(os.path.join(path, 'index.dict'), 'w') as f:
        for topic, data, timestamp in messages:
            payload = payload_of(data)
            writer.write(topic, payload, timestamp)
            f.write(f'{topic}\t{timestamp}\n')
    del writer
    gc.collect()
    return Path(path)


def reader_entries(bag: Rosbag2, topics=None) -> dict[str, list[tuple[int, bytes]]]:
    """Ground truth: what the storage plugin reader returns, index not involved."""
    start = Time(nanoseconds=0)
    end = Time(nanoseconds=BASE_TIME_NS + 1000 * STEP_NS)
    entries = {}
    for entry in bag.entries_in_range_generator(start, end, topics):
        entries.setdefault(entry.topic, []).append((entry.timestamp, entry.data))
    for topic in entries:
        entries[topic].sort()
    return entries


@pytest.fixture(params=['mcap', 'sqlite3'])
def bag_path(request, tmp_path_factory) -> Path:
    """Return a bag with two topics, once per available storage."""
    return write_bag(str(tmp_path_factory.mktemp('dict') / 'bag'), request.param)


@pytest.fixture
def bag(bag_path: Path) -> Rosbag2:
    return Rosbag2(str(bag_path))


@pytest.fixture
def opened_index(bag: Rosbag2) -> Generator[DictIndex, None, None]:
    # retain only DictIndex plugin
    bag._index_plugin_classes = [DictIndex]

    index = bag._get_index()
    assert isinstance(index, DictIndex)
    yield index
    index.close()


@pytest.fixture
def counting_index(opened_index: DictIndex, monkeypatch) \
        -> tuple[DictIndex, list[tuple[str, int]]]:
    """Return an index that records every payload its backend reads."""
    reads = []
    read_next = opened_index._bag_reader.read_next

    def counted(self):
        reads.append(1)
        return read_next(self)

    monkeypatch.setattr(type(opened_index._bag_reader), 'read_next', counted)
    return opened_index, reads


def test_index_contents(opened_index: BagIndex):
    """Every query of the generic interface, against the messages as written."""
    expected = expected_messages()
    index = opened_index
    assert index.stats() == IndexStats(len(expected), len(MESSAGES))
    assert len(index) == len(expected)
    assert sorted(index.topics()) == sorted(expected)
    for topic in expected:
        assert topic in index
        stamps = list(expected[topic])
        assert list(index.timestamps(topic)) == stamps

        for probe in PROBE_STAMPS:
            want_stamp = expected_stamp_at_or_before(stamps, probe)
            assert index.timestamp_at_or_before(topic, probe) == want_stamp
            assert index._position_at_or_before(topic, probe) == \
                (stamps.index(want_stamp) if want_stamp is not None else None)
            if want_stamp is None:
                assert index.timestamp_at_or_before(topic, probe) is None
            else:
                ts = index.timestamp_at_or_before(topic, probe)
                assert ts == want_stamp

            want_stamp = expected_stamp_after(stamps, probe)
            assert index.timestamp_after(topic, probe) == want_stamp
            if want_stamp is None:
                assert index.timestamp_after(topic, probe) is None
            else:
                assert index.timestamp_after(topic, probe) == want_stamp

        for stamp in expected[topic]:
            assert index.timestamp_at_or_before(topic, stamp) == stamp
        assert index.timestamp_at_or_before(topic, stamps[0] + 1) != stamps[0] + 1

    assert list(index.timestamps_in_range(
        TOPIC_A, BASE_TIME_NS, BASE_TIME_NS + 2 * STEP_NS)) == \
        [BASE_TIME_NS, BASE_TIME_NS + STEP_NS, BASE_TIME_NS + 2 * STEP_NS]
    assert list(index.timestamps_in_range(TOPIC_A, 0, BASE_TIME_NS - 1)) == []
    assert index.any_timestamp_at_or_before(BASE_TIME_NS) == (BASE_TIME_NS, TOPIC_A)
    assert index.any_timestamp_at_or_before(BASE_TIME_NS + STEP_NS // 2) == \
        (BASE_TIME_NS + STEP_NS // 2, TOPIC_B)
    assert index.any_timestamp_after(BASE_TIME_NS) == (BASE_TIME_NS + STEP_NS // 2, TOPIC_B)
    assert index.any_timestamp_after(BASE_TIME_NS + 5 * STEP_NS + STEP_NS // 2) is None

    # A topic the bag does not have behaves like an empty one
    assert 'not_a_topic' not in index
    assert list(index.timestamps('not_a_topic')) == []
    assert index.timestamp_at_or_before('not_a_topic', BASE_TIME_NS) is None
    assert index.timestamp_after('not_a_topic', BASE_TIME_NS) is None
    assert index.timestamp_at_or_before('not_a_topic', BASE_TIME_NS) is None
    assert index.timestamps_in_range('not_a_topic', 0, 2 ** 62) == ()


def test_index_agrees_with_the_storage_plugin(bag: Rosbag2, opened_index: BagIndex):
    """The index is not allowed to know more or less than the reader does."""
    entries = reader_entries(bag)
    index = opened_index
    assert sorted(index.topics()) == sorted(entries)
    for topic, topic_entries in entries.items():
        stamps = [stamp for stamp, _ in topic_entries]
        assert list(index.timestamps(topic)) == stamps
        for probe in PROBE_STAMPS:
            want_stamp = expected_stamp_at_or_before(stamps, probe)
            assert index.timestamp_at_or_before(topic, probe) == want_stamp
            if want_stamp is None:
                assert index.timestamp_at_or_before(topic, probe) is None
            else:
                assert index.timestamp_at_or_before(topic, probe) == want_stamp
            want_stamp = expected_stamp_after(stamps, probe)
            assert index.timestamp_after(topic, probe) == want_stamp
            if want_stamp is not None:
                assert index.timestamp_after(topic, probe) == want_stamp


def test_timestamp_queries_never_read_a_payload(
        counting_index: tuple[BagIndex, list[tuple[str, int]]]):
    """The point of the index: playhead positions come without payloads."""
    index, reads = counting_index
    stamps = {topic: list(index.timestamps(topic)) for topic in index.topics()}
    for probe in PROBE_STAMPS:
        for topic, topic_stamps in stamps.items():
            assert index.timestamp_at_or_before(topic, probe) == \
                expected_stamp_at_or_before(topic_stamps, probe)
            assert index.timestamp_after(topic, probe) == \
                expected_stamp_after(topic_stamps, probe)
            index.timestamps_in_range(topic, probe, probe + STEP_NS)
        index.any_timestamp_at_or_before(probe)
        index.any_timestamp_after(probe)
    assert reads == []


def test_rosbag2_timestamps_come_from_the_index(
        bag: Rosbag2, opened_index: DictIndex, monkeypatch):
    """Rosbag2 answers the timestamp queries from the index, and nothing else."""
    entries = reader_entries(bag)

    reads = []
    read_next_ext = opened_index._bag_reader.read_next_ext

    def counted(self):
        reads.append(1)
        return read_next_ext()

    monkeypatch.setattr(type(opened_index._bag_reader), 'read_next_ext', counted)

    for topic, topic_entries in entries.items():
        stamps = [stamp for stamp, _ in topic_entries]
        for probe in PROBE_STAMPS:
            want = expected_stamp_at_or_before(stamps, probe)
            assert bag.get_entry_timestamp(Time(nanoseconds=probe), topic) == want
            assert bag.get_entry_timestamp_after(Time(nanoseconds=probe), topic) == \
                expected_stamp_after(stamps, probe)
        assert bag.get_entry_timestamp(Time(nanoseconds=stamps[-1] + 1), 'not_a_topic') is None
    assert reads == []

    # All topics of the bag at once, which is how the playhead is resolved
    assert bag.get_entry_timestamp(Time(nanoseconds=BASE_TIME_NS + STEP_NS)) == \
        BASE_TIME_NS + STEP_NS
    assert bag.get_entry_timestamp_after(Time(nanoseconds=BASE_TIME_NS + STEP_NS)) == \
        BASE_TIME_NS + STEP_NS + STEP_NS // 2
    assert reads == []

    # Payloads are still right, and are read once per query
    entry = bag.get_entry(Time(nanoseconds=BASE_TIME_NS + STEP_NS), TOPIC_A)
    assert (entry.timestamp, entry.data) == (
        BASE_TIME_NS + STEP_NS, dict(entries[TOPIC_A])[BASE_TIME_NS + STEP_NS])
    assert len(reads) == 1
    assert bag.deserialize_entry(entry)[0].data == 'a1'

    timestamps = bag.entries_timestamps_in_range(
        Time(nanoseconds=BASE_TIME_NS), Time(nanoseconds=BASE_TIME_NS + 2 * STEP_NS))
    assert {topic: list(stamps) for topic, stamps in timestamps.items()} == \
        {topic: [stamp for stamp, _ in topic_entries
                 if BASE_TIME_NS <= stamp <= BASE_TIME_NS + 2 * STEP_NS]
         for topic, topic_entries in entries.items()}
    assert len(reads) == 1


def test_rosbag2_without_index_still_answers(bag: Rosbag2, monkeypatch):
    """Without a backend for index storage, Rosbag2 falls back to the reader."""
    bag._index_plugin_classes = []
    assert bag._get_index() is None
    assert bag.entries_timestamps_in_range(
        Time(nanoseconds=0), Time(nanoseconds=BASE_TIME_NS + 10 * STEP_NS)) is None

    entries = reader_entries(bag)
    bag_dir = bag.bag_path
    for topic, topic_entries in entries.items():
        stamps = [stamp for stamp, _ in topic_entries]
        for probe in PROBE_STAMPS:
            # A bag per query: the sequential reader is stateful, get_entry()
            # rewinds it into the opposite read order, so consecutive queries
            # on one bag interfere with each other. With an index there is no
            # reader involved at all, which is the other thing the index buys.
            assert Rosbag2(bag_dir).get_entry_timestamp(Time(nanoseconds=probe), topic) == \
                expected_stamp_at_or_before(stamps, probe)
            assert Rosbag2(bag_dir).get_entry_timestamp_after(Time(nanoseconds=probe), topic) == \
                expected_stamp_after(stamps, probe)
        last = stamps[-1]
        assert Rosbag2(bag_dir).get_entry_timestamp(
            Time(nanoseconds=last), topic) == last
        assert Rosbag2(bag_dir).get_entry_timestamp(
            Time(nanoseconds=last), 'not_a_topic') is None

#
# def test_sqlite_index_merges_split_files(tmp_path):
#     """Messages of one topic spread over several files are merged in order."""
#     first = write_bag_or_skip(str(tmp_path / 'first'), 'sqlite3',
#                               [m for i, m in enumerate(MESSAGES) if i % 2 == 0])
#     second = write_bag_or_skip(str(tmp_path / 'second'), 'sqlite3',
#                                [m for i, m in enumerate(MESSAGES) if i % 2])
#
#     files = data_files(first, SQLiteIndex) + data_files(second, SQLiteIndex)
#     assert len(files) == 2
#     index = SQLiteIndex(files)
#     expected = expected_messages()
#     try:
#         assert index.stats() == IndexStats(len(expected), len(MESSAGES))
#         for topic, entries_of_topic in expected.items():
#             stamps = [stamp for stamp in entries_of_topic]
#             assert list(index.timestamps(topic)) == stamps
#             assert list(index.timestamps(topic)) == sorted(index.timestamps(topic))
#             for stamp, payload in entries_of_topic:
#                 assert index.entry_at(topic, stamp) == (payload, stamp)
#             assert index.entry_at_or_before(
#                 topic, stamps[-1] + STEP_NS) == (dict(entries_of_topic)[stamps[-1]], stamps[-1])
#     finally:
#         index.close()
#
#
# def test_sqlite_index_refuses_to_index_anything_else(tmp_path, sqlite_bag):
#     """A file that is not a rosbag2 SQLite3 bag must be refused, not guessed."""
#     not_a_database = tmp_path / 'not_a.db3'
#     not_a_database.write_bytes(b'this is not a sqlite database')
#     with pytest.raises(SqliteIndexError):
#         SQLiteIndex([str(not_a_database)])
#
#     foreign_database = tmp_path / 'foreign.db3'
#     connection = sqlite3.connect(foreign_database)
#     connection.execute('CREATE TABLE readings (stamp INTEGER, value REAL)')
#     connection.commit()
#     connection.close()
#     with pytest.raises(SqliteIndexError):
#         SQLiteIndex([str(foreign_database)])
#
#     missing = tmp_path / 'missing.db3'
#     with pytest.raises(SqliteIndexError):
#         SQLiteIndex([str(missing)])
#
#     # An index that failed to build holds nothing open
#     index = SQLiteIndex(data_files(sqlite_bag, SQLiteIndex))
#     index.close()
#     with pytest.raises(SqliteIndexError):
#         index.entry_at_or_before(TOPIC_A, BASE_TIME_NS)
#
#
# def test_sqlite_index_never_writes_to_the_bag(sqlite_bag):
#     index = SQLiteIndex(data_files(sqlite_bag, SQLiteIndex))
#     try:
#         with pytest.raises(sqlite3.OperationalError):
#             index.files[0]._connection.execute('DELETE FROM messages')
#         with pytest.raises((sqlite3.OperationalError, sqlite3.Warning)):
#             index.files[0]._connection.execute('DROP TABLE messages')
#     finally:
#         index.close()
#
#
# def test_sqlite_index_reads_from_several_threads_at_once(sqlite_bag):
#     """Payload reads happen in one loader thread per topic in rqt_bag."""
#     index = SQLiteIndex(data_files(sqlite_bag, SQLiteIndex))
#     expected = expected_messages()
#     failures = []
#
#     def read_topic(topic):
#         for stamp, payload in expected[topic]:
#             for _ in range(20):
#                 if index.message_at(topic, stamp) != payload:
#                     failures.append((topic, stamp))
#
#     try:
#         threads = [threading.Thread(target=read_topic, args=(topic,))
#                    for topic in expected for _ in range(3)]
#         for thread in threads:
#             thread.start()
#         for thread in threads:
#             thread.join()
#         assert failures == []
#     finally:
#         index.close()
