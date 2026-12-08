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

from array import array
import gc
import os
from pathlib import Path
from typing import Generator, override

import pytest

from rclpy.serialization import serialize_message
from rclpy.time import Time

import rosbag2_py
from rosbag2_py import BagMetadata, StorageFilter

from rqt_bag.bag_index import BagIndex, BagReader, IndexStats, sorted_topic_index
from rqt_bag.rosbag2 import (
    DISABLE_INDEX_ENVIRONMENT_VARIABLE, get_index_plugin_classes, Rosbag2)
from std_msgs.msg import String

INDEX_PLUGINS_XML = Path(__file__).parents[1] / 'index_plugins.xml'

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

    def _message_at(self, topic: str, position: int) -> bytes:
        stamp = self._timestamps(topic)[position]
        self._bag_reader.set_read_order(rosbag2_py.ReadOrder(reverse=True))
        self._bag_reader.seek(stamp)
        self._bag_reader.set_filter(StorageFilter(topics=[topic]))
        if self._bag_reader.has_next():
            _, data, _ = self._bag_reader.read_next()
            self._bag_reader.reset_filter()
            return data
        else:
            self._bag_reader.reset_filter()
            return None


def as_lists(arrays) -> tuple:
    """Compare arrays by their contents, arrays do not compare equal as a whole."""
    return tuple(list(values) for values in arrays)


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
    return Rosbag2(str(bag_path), index_plugin_classes=[DictIndex])


@pytest.fixture
def opened_index(bag: Rosbag2) -> Generator[DictIndex, None, None]:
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

    reads_next = []
    read_next_ext = opened_index._bag_reader.read_next_ext

    def counted_read_next(self):
        reads_next.append(1)
        return read_next_ext()

    reads_message_at = []
    message_at = opened_index._message_at

    def counted_message_at(self, topic, position):
        reads_message_at.append(1)
        return message_at(topic, position)

    monkeypatch.setattr(type(opened_index._bag_reader), 'read_next_ext', counted_read_next)
    monkeypatch.setattr(type(opened_index), '_message_at', counted_message_at)

    for topic, topic_entries in entries.items():
        stamps = [stamp for stamp, _ in topic_entries]
        for probe in PROBE_STAMPS:
            want = expected_stamp_at_or_before(stamps, probe)
            assert bag.get_entry_timestamp(Time(nanoseconds=probe), topic) == want
            assert bag.get_entry_timestamp_after(Time(nanoseconds=probe), topic) == \
                expected_stamp_after(stamps, probe)
        assert bag.get_entry_timestamp(Time(nanoseconds=stamps[-1] + 1), 'not_a_topic') is None
    assert reads_next == []

    # All topics of the bag at once, which is how the playhead is resolved
    assert bag.get_entry_timestamp(Time(nanoseconds=BASE_TIME_NS + STEP_NS)) == \
        BASE_TIME_NS + STEP_NS
    assert bag.get_entry_timestamp_after(Time(nanoseconds=BASE_TIME_NS + STEP_NS)) == \
        BASE_TIME_NS + STEP_NS + STEP_NS // 2
    assert reads_next == []

    # Payloads are still right, and are read once per query (via the index)
    entry = bag.get_entry(Time(nanoseconds=BASE_TIME_NS + STEP_NS), TOPIC_A)
    assert (entry.timestamp, entry.data) == (
        BASE_TIME_NS + STEP_NS, dict(entries[TOPIC_A])[BASE_TIME_NS + STEP_NS])
    assert len(reads_next) == 0
    assert len(reads_message_at) == 1
    assert bag.deserialize_entry(entry)[0].data == 'a1'

    timestamps = bag.entries_timestamps_in_range(
        Time(nanoseconds=BASE_TIME_NS), Time(nanoseconds=BASE_TIME_NS + 2 * STEP_NS))
    assert {topic: list(stamps) for topic, stamps in timestamps.items()} == \
        {topic: [stamp for stamp, _ in topic_entries
                 if BASE_TIME_NS <= stamp <= BASE_TIME_NS + 2 * STEP_NS]
         for topic, topic_entries in entries.items()}
    assert len(reads_next) == 0
    assert len(reads_message_at) == 1


def test_rosbag2_without_index_still_answers(bag_path: Path):
    """Without a backend for index storage, Rosbag2 falls back to the reader."""
    bag = Rosbag2(str(bag_path), index_plugin_classes=[])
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


@pytest.mark.parametrize('with_numpy', (True, False))
def test_sorted_topic_index(with_numpy: bool, monkeypatch):
    """Merging and sorting the arrays of a topic gives the order of the reader."""
    if not with_numpy:
        monkeypatch.setattr('rqt_bag.bag_index._load_numpy', lambda: None)

    # an empty topic, e.g. one recorded but never published to
    assert as_lists(sorted_topic_index([])) == ([], [], [])

    # one file in timestamp order, the common case: the arrays are the index
    ordered = (array('q', [1, 2, 3]), array('q', [7, 8, 9]), array('q', [0, 1, 2]))
    assert as_lists(sorted_topic_index([ordered])) == as_lists(ordered)

    # one file out of order, e.g. of a bag recorded by several publishers
    unordered = (array('q', [3, 1, 2]), array('q', [9, 7, 8]), array('q', [2, 0, 1]))
    assert as_lists(sorted_topic_index([unordered])) == as_lists(ordered)

    # several files: messages sharing a timestamp keep the order they were read in
    first = (array('q', [1, 5]), array('q', [0, 0]), array('q', [0, 1]))
    second = (array('q', [1, 3]), array('q', [1, 1]), array('q', [0, 0]))
    assert as_lists(sorted_topic_index([first, second])) == (
        [1, 1, 3, 5], [0, 1, 1, 0], [0, 0, 0, 1])


def test_rosbag2_entries_without_topic_hold_the_payload(bag: Rosbag2):
    """
    Verify that Entry.data is a payload, whichever topic the entry is of.

    Without a topic the entry of whichever topic is nearest to the stamp is
    returned, which takes a different path through the index than the entry of a
    topic that is asked for by name.
    """
    stamp = Time(nanoseconds=BASE_TIME_NS + STEP_NS)
    for entry in (bag.get_entry(stamp), bag.get_entry_after(stamp)):
        assert entry is not None
        assert entry.topic in (TOPIC_A, TOPIC_B)
        assert isinstance(entry.data, bytes)
        assert bag.deserialize_entry(entry)[0].data in ('a1', 'b1')


def test_index_can_be_switched_off(bag_path: Path, monkeypatch):
    """Reading a bag through its storage plugin only stays possible on purpose."""
    monkeypatch.setenv(DISABLE_INDEX_ENVIRONMENT_VARIABLE, '1')
    monkeypatch.setattr('rqt_bag.rosbag2._index_plugin_classes', [DictIndex])
    assert get_index_plugin_classes() == []
    bag = Rosbag2(str(bag_path))
    assert bag._get_index() is None
    assert bag.entries_timestamps_in_range(
        Time(nanoseconds=0), Time(nanoseconds=BASE_TIME_NS + 10 * STEP_NS)) is None
    entry = bag.get_entry(Time(nanoseconds=BASE_TIME_NS), TOPIC_A)
    assert entry is not None
    assert bag.deserialize_entry(entry)[0].data == 'a0'
