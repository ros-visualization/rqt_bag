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
  of having an index,
* the base class the array backends share merges the files of a bag, reports
  progress and declines a bag the same way, whatever the storage is.
"""

from array import array
import gc
import os
from pathlib import Path
from typing import Callable, Generator, override

import pytest

from rclpy.serialization import serialize_message
from rclpy.time import Time

import rosbag2_py
from rosbag2_py import BagMetadata, StorageFilter

from rqt_bag.bag_index import (
    ArrayBackedIndex, ArrayBackedIndexFile, BagIndex, BagIndexError, BagNotSupported,
    BagReader, IndexStats, LOCATION_BITS, MessageIndexArrayData, sorted_topic_index,
    unpack_message_location)
from rqt_bag.rosbag2 import (
    DISABLE_INDEX_ENVIRONMENT_VARIABLE, get_index_plugin_classes, Rosbag2)
from std_msgs.msg import String

INDEX_PLUGINS_XML = Path(__file__).parents[1] / 'index_plugins.xml'

TOPIC_A = '/alpha'
TOPIC_B = '/beta'
TOPIC_C = '/gamma'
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

    def __init__(self, bag_path: Path, bag_metadata: BagMetadata, bag_reader: BagReader,
                 progress_cb: Callable[[int], None] | None = None):
        super().__init__(bag_path, bag_metadata, bag_reader)
        self.messages = {}
        self.do_not_count = False
        index_path = bag_path.joinpath('index.dict')
        if index_path.exists():
            if progress_cb:
                progress_cb(0)
            with open(index_path) as f:
                for line in f:
                    topic, timestamp = line.rstrip('\n').split('\t')
                    self.messages.setdefault(topic, []).append(int(timestamp))
            if progress_cb:
                progress_cb(100)

    @staticmethod
    @override
    def is_bag_supported(bag_path: Path, bag_metadata: BagMetadata) -> bool:
        return bag_path.joinpath('index.dict').exists()

    @override
    def topics(self):
        return sorted(self.messages)

    @override
    def _timestamps(self, topic):
        return list(self.messages.get(topic, ()))

    @override
    def _message_at(self, topic: str, position: int) -> bytes:
        stamp = self._timestamps(topic)[position]
        self._bag_reader.set_read_order(rosbag2_py.ReadOrder(reverse=True))
        self._bag_reader.seek(stamp)
        self._bag_reader.set_filter(StorageFilter(topics=[topic]))
        if self._bag_reader.has_next():
            self.do_not_count = True
            _, data, _, _ = self._bag_reader.read_next_ext()
            self.do_not_count = False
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
    read_next_ext = opened_index._bag_reader.read_next_ext

    def counted(self):
        if not opened_index.do_not_count:
            reads.append(1)
        return read_next_ext(self)

    monkeypatch.setattr(type(opened_index._bag_reader), 'read_next_ext', counted)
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
        if not opened_index.do_not_count:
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


def test_the_index_is_used_unless_it_is_switched_off(monkeypatch):
    monkeypatch.delenv(DISABLE_INDEX_ENVIRONMENT_VARIABLE, raising=False)
    monkeypatch.setattr('rqt_bag.rosbag2._index_plugin_classes', [DictIndex])
    assert get_index_plugin_classes() == [DictIndex]


FAKE_STORAGE_ID = 'fake'
FAKE_BAG_PATH = '/fake/bag'


class FakeBagFile(ArrayBackedIndexFile):
    """
    One file of a bag whose messages are only kept in memory.

    What it hands to the base class is what a real backend hands it: the place of
    a message within the file as its location, its place within its topic as its
    offset, and the index of the file packed into the location.

    The payload of every message names the file it is in, so reading a message
    proves which file the index asked for it, and a location a file never handed
    out raises instead of answering with a message of a different file.
    """

    def __init__(self, name: str, messages: list[tuple[str, int, str]], *,
                 weight: float = 1.0, parse_error: Exception | None = None):
        """
        Describe one file of a bag that is not written to disk.

        :param name: name of this file within the bag
        :param messages: (topic, timestamp, payload) in the order of the file
        :param weight: what :attr:`progress_weight` is to report
        :param parse_error: exception to raise instead of an index, if any
        """
        self.name = name
        self.messages = messages
        self.weight = weight
        self.parse_error = parse_error
        # what the tests check the base class did with this file
        self.closed = 0
        self.parsed_as: int | None = None
        self.reads: list[tuple[int, int]] = []
        self.offsets: dict[int, int] = {}

    @property
    @override
    def progress_weight(self) -> float:
        return self.weight

    @override
    def parse_message_indexes(self, file_index: int,
                              progress_cb: Callable[[int], None] | None = None) \
            -> dict[str, MessageIndexArrayData]:
        self.parsed_as = file_index
        if self.parse_error is not None:
            raise self.parse_error
        # a file reports its own progress from 0 to 100, the base scales it down
        for step in (0, 50, 100):
            if progress_cb is not None:
                progress_cb(step)
        indexes: dict[str, MessageIndexArrayData] = {}
        for location, (topic, timestamp, _) in enumerate(self.messages):
            stamps, locations, offsets = indexes.setdefault(
                topic, (array('q'), array('q'), array('q')))
            offset = len(stamps)
            stamps.append(timestamp)
            locations.append((file_index << LOCATION_BITS) + location)
            offsets.append(offset)
            self.offsets[location] = offset
        return indexes

    @override
    def read_message(self, location: int, offset: int) -> bytes:
        self.reads.append((location, offset))
        if self.offsets.get(location) != offset:
            raise BagIndexError(f'{self.name} never handed out {location}+{offset}')
        return self.messages[location][2].encode()

    @override
    def close(self) -> None:
        self.closed += 1


class FakeIndex(ArrayBackedIndex[FakeBagFile]):
    """
    A backend written on top of :class:`ArrayBackedIndex`, as small as one can be.

    It only says which files of the bag to index and how to open one of them, so
    everything the tests below check is done by the base class.
    """

    def __init__(self, files: list[FakeBagFile], *,
                 progress_cb: Callable[[int], None] | None = None,
                 message_count: int | None = None):
        # the constructor of the base class opens the files, so which ones the
        # bag is made of have to be known before it runs
        self.openable = {file.name: file for file in files}
        # the phases of the build the base class reported, in order
        self.phases: list[ArrayBackedIndex.LoadPhase] = []
        metadata = BagMetadata()
        metadata.storage_identifier = FAKE_STORAGE_ID
        metadata.relative_file_paths = [file.name for file in files]
        metadata.message_count = sum(len(file.messages) for file in files) \
            if message_count is None else message_count
        super().__init__(FAKE_BAG_PATH, metadata, None, progress_cb)

    @staticmethod
    @override
    def is_bag_supported(bag_path: Path, bag_metadata: BagMetadata) -> bool:
        return bag_metadata.storage_identifier == FAKE_STORAGE_ID

    @staticmethod
    @override
    def _get_relevant_paths(bag_metadata: BagMetadata) -> list[str]:
        return list(bag_metadata.relative_file_paths)

    @override
    def _open_file(self, path: Path) -> FakeBagFile:
        return self.openable[path.name]

    @override
    def _log_phase(self, phase: 'ArrayBackedIndex.LoadPhase', seconds: float) -> None:
        self.phases.append(phase)
        super()._log_phase(phase, seconds)


class UnopenableFileIndex(FakeIndex):
    """A backend that cannot read one of the files of its bag, as a corrupt db3 is."""

    def __init__(self, files: list[FakeBagFile], broken: str = 'second'):
        self.broken = broken
        super().__init__(files)

    @override
    def _open_file(self, path: Path) -> FakeBagFile:
        if path.name == self.broken:
            raise BagIndexError(f'{path.name} is not a file of this storage')
        return super()._open_file(path)


class UnindexableFileIndex(FakeIndex):
    """A backend that opens a file and finds nothing to index in it, as MCAP does."""

    @override
    def _file_opened(self, file: FakeBagFile) -> None:
        if file.name == 'second':
            raise BagNotSupported('the second file holds no message index')


@pytest.fixture
def fake_files() -> list[FakeBagFile]:
    """
    Two files of one bag that share their topics and interleave their messages.

    Both files hold a message of `TOPIC_A` at the very first timestamp, and every
    message of one file shares its location with a message of the other, so an
    index that mixed up the two files cannot answer with the right payload. The
    messages of the second file are written out of timestamp order, and `TOPIC_C`
    is only in that one.
    """
    return [
        FakeBagFile('first', [
            (TOPIC_A, BASE_TIME_NS, 'first:a0'),
            (TOPIC_B, BASE_TIME_NS + STEP_NS, 'first:b0'),
            (TOPIC_A, BASE_TIME_NS + 2 * STEP_NS, 'first:a1'),
            (TOPIC_B, BASE_TIME_NS + 3 * STEP_NS, 'first:b1'),
        ]),
        FakeBagFile('second', [
            (TOPIC_A, BASE_TIME_NS + 4 * STEP_NS, 'second:a0'),
            (TOPIC_A, BASE_TIME_NS, 'second:a1'),
            (TOPIC_B, BASE_TIME_NS + STEP_NS // 2, 'second:b0'),
            (TOPIC_C, BASE_TIME_NS + 5 * STEP_NS, 'second:c0'),
        ]),
    ]


def expected_fake_index(files: list[FakeBagFile]) -> dict[str, list[tuple[int, str]]]:
    """Return the (timestamp, payload) pairs of every topic, in the order of the reader."""
    entries: dict[str, list[tuple[tuple[int, int, int], str]]] = {}
    for file_index, file in enumerate(files):
        for location, (topic, timestamp, payload) in enumerate(file.messages):
            entries.setdefault(topic, []).append(
                ((timestamp, file_index, location), payload))
    return {topic: [(key[0], payload) for key, payload in sorted(entries[topic])]
            for topic in sorted(entries)}


def weighted_files(weights: list[float]) -> list[FakeBagFile]:
    """Return the files of one bag with the given weights, holding two messages each."""
    return [
        FakeBagFile(
            f'file{file_index}',
            [(TOPIC_A, BASE_TIME_NS + 100 * file_index + position,
              f'file{file_index}:{position}') for position in range(2)],
            weight=weight)
        for file_index, weight in enumerate(weights)
    ]


@pytest.mark.parametrize('with_numpy', (True, False))
def test_the_base_merges_the_files_of_the_bag(
        fake_files: list[FakeBagFile], with_numpy: bool, monkeypatch):
    """
    A backend only says what to open, the base class indexes all files of it.

    The merging and the sorting of the files is the part of the base class that
    has two implementations, so it is checked with and without numpy.
    """
    if not with_numpy:
        monkeypatch.setattr('rqt_bag.bag_index._load_numpy', lambda: None)
    expected = expected_fake_index(fake_files)
    with FakeIndex(fake_files) as index:
        assert index.files == fake_files
        # every file was parsed as the file of the bag it is
        assert [file.parsed_as for file in fake_files] == [0, 1]
        assert index.topics() == sorted(expected)
        assert index.stats() == IndexStats(
            len(expected), sum(len(file.messages) for file in fake_files))

        for topic, entries in expected.items():
            assert list(index.timestamps(topic)) == [timestamp for timestamp, _ in entries]
            # positions, because two messages of a topic share their timestamp
            for position, (timestamp, payload) in enumerate(entries):
                assert index._message_at(topic, position) == payload.encode()
                assert index.timestamp_at_or_before(topic, timestamp) == timestamp

        # the message of a topic only one file holds is found all the same
        assert list(index.timestamps(TOPIC_C)) == [BASE_TIME_NS + 5 * STEP_NS]
        # of two messages sharing a timestamp, the later file wins the tie
        assert index.entry_at_or_before(TOPIC_A, BASE_TIME_NS) == \
            ('second:a1'.encode(), BASE_TIME_NS)
        # and a query over the files holds every message it reaches
        assert list(index.timestamps_in_range(
            TOPIC_A, BASE_TIME_NS + STEP_NS, BASE_TIME_NS + 4 * STEP_NS)) == \
            [BASE_TIME_NS + 2 * STEP_NS, BASE_TIME_NS + 4 * STEP_NS]

    assert [file.closed for file in fake_files] == [1, 1]
    index.close()  # the interface says closing twice is allowed


@pytest.mark.parametrize('weights, expected', [
    # one huge and one tiny file: the tiny one is not half the work of the bag
    ([99, 1], [0, 49, 99, 100]),
    # files of the same weight share the bar evenly
    ([1, 1], [0, 25, 50, 75, 100]),
    # one file has the whole bar to itself
    ([7], [0, 50, 100]),
    # weights that say nothing at all must not divide by zero
    ([0, 0], [0, 100]),
])
def test_the_progress_is_the_share_of_each_file(weights: list[float], expected: list[int]):
    """One huge file must not look like half the work of a bag of many files."""
    progress: list[int] = []
    index = FakeIndex(weighted_files(weights), progress_cb=progress.append)
    index.close()
    assert progress == expected


@pytest.mark.parametrize('message_count, declined', [
    # metadata that counts fewer messages than the bag holds: the index is used
    (0, None),
    (5, None),
    # an index holding fewer messages than the bag announces would hide messages
    (9, 'index has 8 messages, which is fewer than 9 from metadata'),
    (1000, 'index has 8 messages, which is fewer than 1000 from metadata'),
])
def test_the_message_count_of_the_metadata_is_checked(
        fake_files: list[FakeBagFile], message_count: int, declined: str | None):
    """A backend trusts the metadata no more than it has to, and says why."""
    if declined is None:
        with FakeIndex(fake_files, message_count=message_count) as index:
            assert index.stats().num_messages == 8
        return
    with pytest.raises(BagNotSupported) as refused:
        FakeIndex(fake_files, message_count=message_count)
    assert str(refused.value) == declined
    # the count is only known once every file was parsed, none of them is left open
    assert [file.closed for file in fake_files] == [1, 1]


@pytest.mark.parametrize('kind, reason', [
    # a file that cannot be read is reported as the bag not opening, naming the file
    ('unopenable', 'failed to open the files of the bag: second is not a file of this storage'),
    # a file that knows the bag is not indexable says so itself, and nothing else
    ('unindexable', 'the second file holds no message index'),
    # a broken message index is wrapped, unlike a file that declines the bag
    ('parse error', 'failed to parse the message indexes: truncated message index'),
    # a file that declines the bag while its own index is read is not wrapped
    ('parse decline', 'the second file holds no message index'),
])
def test_a_bag_declined_while_it_is_opened_closes_its_files(
        fake_files: list[FakeBagFile], kind: str, reason: str):
    """
    A bag that declines an index says why, and does not leave its files open.

    The reason is all the user sees in the log of a bag that silently lost its
    speedup, so a file that knows the bag is not indexable must not have its
    reason turned into "failed to read something", which reads like a corrupt bag.
    """
    first, second = fake_files
    with pytest.raises(BagNotSupported) as declined:
        if kind == 'unopenable':
            UnopenableFileIndex(fake_files)
        elif kind == 'unindexable':
            UnindexableFileIndex(fake_files)
        else:
            second.parse_error = (
                BagIndexError('truncated message index') if kind == 'parse error'
                else BagNotSupported('the second file holds no message index'))
            FakeIndex(fake_files)
    assert str(declined.value) == reason
    assert first.closed == 1
    # the file that made the bag decline was opened, except when it could not be
    assert second.closed == (0 if kind == 'unopenable' else 1)


def test_every_phase_of_the_build_is_reported(fake_files: list[FakeBagFile]):
    """
    A backend extending :meth:`ArrayBackedIndex._log_phase` sees every phase once.

    The MCAP backend reports the chunks it read in two of the phases and lets the
    base class report the rest, so a phase the base class stopped announcing, or
    started to announce twice, would go unnoticed in the real backends.
    """
    index = FakeIndex(fake_files)
    try:
        assert index.phases == [
            ArrayBackedIndex.LoadPhase.START,
            ArrayBackedIndex.LoadPhase.OPEN,
            ArrayBackedIndex.LoadPhase.INDEX_PARSE,
            ArrayBackedIndex.LoadPhase.INDEX_BUILD,
            ArrayBackedIndex.LoadPhase.INDEX_FINISHED,
        ]
    finally:
        index.close()


def test_a_backend_can_allow_fewer_files_than_the_base(fake_files: list[FakeBagFile]):
    """The limit of the base class is a ceiling, not a target to reach."""

    class SingleFileIndex(FakeIndex):
        """A backend that indexes a bag of one file only."""

        MAX_FILES = 1

    with pytest.raises(BagNotSupported) as declined:
        SingleFileIndex(fake_files)
    assert str(declined.value) == 'the bag is made of 2 files, at most 1 can be indexed'
    # the bag was declined before any file was opened
    assert [file.closed for file in fake_files] == [0, 0]


def test_the_file_limit_of_the_base_class_fits_a_message_location():
    """No bag of the largest indexable size can overflow the packed locations."""
    largest_file_index = ArrayBackedIndex.MAX_FILES - 1
    packed = array('q', [largest_file_index << LOCATION_BITS])
    assert unpack_message_location(packed[0]) == (largest_file_index, 0)
    # one file more than the base class allows does not fit any more
    with pytest.raises(OverflowError):
        array('q', [(largest_file_index + 1) << LOCATION_BITS])


def test_a_bag_without_files_is_an_empty_index():
    """Nothing to index is not an error, it is an index that knows no message."""
    progress: list[int] = []
    index = FakeIndex([], progress_cb=progress.append)
    assert index.topics() == []
    assert index.stats() == IndexStats(0, 0)
    assert len(index) == 0
    assert TOPIC_A not in index
    assert list(index.timestamps(TOPIC_A)) == []
    assert index.entry_at_or_before(TOPIC_A, BASE_TIME_NS) is None
    assert index.any_timestamp_at_or_before(BASE_TIME_NS) is None
    assert progress == [0, 100]
    index.close()


@pytest.mark.parametrize('value, expected', [
    (None, [DictIndex]), ('', [DictIndex]), ('0', [DictIndex]),
    ('False', [DictIndex]), ('false', [DictIndex]), ('1', []), ('true', [])])
def test_the_index_is_used_unless_the_variable_says_otherwise(value, expected, monkeypatch):
    """Only a value that means off switches the index off."""
    monkeypatch.delenv(DISABLE_INDEX_ENVIRONMENT_VARIABLE, raising=False)
    if value is not None:
        monkeypatch.setenv(DISABLE_INDEX_ENVIRONMENT_VARIABLE, value)
    monkeypatch.setattr('rqt_bag.rosbag2._index_plugin_classes', [DictIndex])
    assert get_index_plugin_classes() == expected
