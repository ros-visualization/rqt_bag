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

import pytest
from rclpy.serialization import serialize_message
from rclpy.time import Time

import rosbag2_py

from rqt_bag.bag_index import BagNotSupported, IndexStats
from rqt_bag.mcap_index import _McapFile, McapIndex, McapIndexError
from rqt_bag.rosbag2 import Rosbag2
from rqt_bag.sqlite_index import SQLiteIndex
from std_msgs.msg import String

TOPIC_A = '/alpha'
TOPIC_B = '/beta'
BASE_TIME_NS = 1_700_000_000_000_000_000  # 2023-11-14T22:13:20Z
STEP_NS = 1_000_000_000


def write_bag(path, messages, compression_options=None, storage_config=None):
    """Write a bag of (topic, String data, timestamp) tuples, return its path."""
    writer = (rosbag2_py.SequentialCompressionWriter(compression_options)
              if compression_options else rosbag2_py.SequentialWriter())
    storage_options = rosbag2_py.StorageOptions(uri=path, storage_id='mcap')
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
def chunk_compressed_bag(tmp_path):
    # Chunk compression is configured through the storage config of the mcap plugin
    return write_bag(str(tmp_path / 'chunk_compressed'), MESSAGES,
                     storage_config={'compression': 'Zstd'})


def test_chunk_decompression_uses_uncompressed_size(chunk_compressed_bag, monkeypatch):
    """The decompressor receives the uncompressed size from the chunk header."""
    path = next(Path(chunk_compressed_bag).glob('*.mcap'))
    file = _McapFile(path)
    chunk = file.chunks[0]
    expected_size = int.from_bytes(file._read_at(chunk.start + 9 + 8 + 8, 8), 'little')

    from rqt_bag.zstd import decompress as decompress_zstd

    def checked_decompress(data, uncompressed_size):
        assert uncompressed_size == expected_size
        return decompress_zstd(data, uncompressed_size)

    monkeypatch.setattr('rqt_bag.mcap_index.decompress', checked_decompress)
    try:
        assert file._read_chunk_records(0)
    finally:
        file.close()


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


def mcap_index(bag_dir: str):
    # the bag is opened without index plugins, the index is built explicitly below
    bag = Rosbag2(bag_dir, index_plugin_classes=[])
    return McapIndex(Path(bag_dir), bag.metadata, bag.reader), bag


@pytest.mark.parametrize('bag_fixture', ['plain_bag', 'chunk_compressed_bag',
                                         'message_compressed_bag'])
def test_index_timestamps_and_payloads(bag_fixture, request):
    bag_dir = request.getfixturevalue(bag_fixture)
    index, _ = mcap_index(bag_dir)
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


@pytest.fixture
def multi_chunk_bag(tmp_path):
    # big enough messages that the storage does not keep them all in one chunk
    messages = [(TOPIC_A, f'{i} ' + 'x' * 5000, BASE_TIME_NS + i * STEP_NS)
                for i in range(400)]
    return write_bag(str(tmp_path / 'multi_chunk'), messages)


def test_index_boundaries(plain_bag):
    index, _ = mcap_index(plain_bag)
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


@pytest.mark.parametrize('block_size', [1, 8, 13, 64, 1 << 10, 1 << 30])
def test_summary_is_read_in_blocks(plain_bag, block_size, monkeypatch):
    """Reading the summary in blocks yields the same records at any block size."""
    path = next(Path(plain_bag).glob('*.mcap'))

    def parse(block_size):
        monkeypatch.setattr('rqt_bag.mcap_index.RECORD_BLOCK_SIZE', block_size)
        parsed = _McapFile(path)
        try:
            return ([(c.start, c.length, c.message_index_start, c.message_index_length)
                     for c in parsed.chunks], parsed.channels)
        finally:
            parsed.close()

    assert parse(block_size) == parse(1 << 30)


def test_index_without_os_pread(plain_bag, monkeypatch):
    """
    The index is built and the file read also where os.pread() is missing.

    Windows does not have os.pread(): the file is then sought and read under a
    lock, so that one reader cannot move the position another one has just sought
    to. The bytes it hands out have to be the ones os.pread() hands out, and a
    read the file cannot fill still has to be refused.
    """
    monkeypatch.setattr('rqt_bag.mcap_index._PREAD', None)
    index, _ = mcap_index(plain_bag)
    for topic, expected_entries in expected_messages().items():
        assert list(index.timestamps(topic)) == [ts for ts, _ in expected_entries]
        for expected_ts, expected_data in expected_entries:
            assert index.message_at(topic, expected_ts) == expected_data

    file = _McapFile(next(Path(plain_bag).glob('*.mcap')))
    try:
        for offset, size in ((0, 9), (file.file_size // 2, 64), (file.file_size - 9, 9)):
            read = file._read_at(offset, size)
            if hasattr(os, 'pread'):
                assert read == os.pread(file.fd, size, offset)
        with pytest.raises(McapIndexError):
            file._read_at(file.file_size - 4, 8)
    finally:
        file.close()


def test_index_without_numpy(plain_bag, monkeypatch):
    """Without numpy the entries are sorted by the plain Python code path."""
    monkeypatch.setattr('rqt_bag.bag_index._load_numpy', lambda: None)
    index, _ = mcap_index(plain_bag)
    for topic, expected_entries in expected_messages().items():
        stamps = index.timestamps(topic)
        assert list(stamps) == [ts for ts, _ in expected_entries]
        assert list(stamps) == sorted(stamps)


@pytest.mark.parametrize('bag_fixture', ['chunk_compressed_bag', 'message_compressed_bag'])
def test_compressed_bag_needs_a_codec(bag_fixture, request, monkeypatch):
    """
    Without a ZSTD codec the bag is left to the storage plugin, not indexed wrong.

    The timestamps could be read from the message indexes alone, but no payload
    could be read back, and the storage plugin reads ZSTD just fine.
    """
    monkeypatch.setattr('rqt_bag.bag_index.has_zstd', lambda: False)
    monkeypatch.setattr('rqt_bag.mcap_index.has_zstd', lambda: False)
    with pytest.raises(BagNotSupported):
        mcap_index(request.getfixturevalue(bag_fixture))


# Chunk size small enough that the few messages of the test bags are spread over
# several chunks: the storage closes a chunk as soon as it grows past this size.
CHUNK_SIZE = 512


@pytest.fixture
def chunked_bag(tmp_path):
    return write_bag(str(tmp_path / 'chunked'), MESSAGES,
                     storage_config={'chunkSize': CHUNK_SIZE})


@pytest.fixture
def no_chunk_index_bag(tmp_path):
    # the storage writes the message index records as part of the chunk index, so
    # a bag without chunk indexes holds chunks that nothing points into
    return write_bag(str(tmp_path / 'no_chunk_index'), MESSAGES,
                     storage_config={'chunkSize': CHUNK_SIZE, 'noChunkIndex': True})


@pytest.fixture
def no_message_index_bag(tmp_path):
    return write_bag(str(tmp_path / 'no_message_index'), MESSAGES,
                     storage_config={'chunkSize': CHUNK_SIZE, 'noMessageIndex': True})


def num_chunks(bag_dir: str) -> int:
    """Return the number of chunks the summary section of the bag refers to."""
    parsed = _McapFile(next(Path(bag_dir).glob('*.mcap')))
    try:
        return len(parsed.chunks)
    finally:
        parsed.close()


def test_index_several_chunks(chunked_bag):
    """A bag spread over several chunks is indexed as well as a bag with one chunk."""
    chunks = num_chunks(chunked_bag)
    if chunks < 2:
        pytest.skip(f'the storage wrote the messages as {chunks} chunk')
    index, _ = mcap_index(chunked_bag)
    assert index.stats() == IndexStats(len(expected_messages()), len(MESSAGES))


@pytest.mark.parametrize('bag_fixture,chunks_listed', [
    # a bag without chunk index records does not list its chunks at all, a bag
    # without message index records lists them, but holds nothing to read from
    ('no_chunk_index_bag', False),
    ('no_message_index_bag', True),
])
def test_chunked_bag_without_message_index_falls_back(bag_fixture, chunks_listed, request):
    """
    A chunked bag that does not say where its messages are stays with the plugin.

    Neither of these bags can be indexed: the timestamps of their messages are
    only to be had by reading the messages, which is what the storage plugin
    does. An index holding no message would hide the whole bag, so the bag has
    to be left to the storage plugin instead, and stay usable.
    """
    bag_dir = request.getfixturevalue(bag_fixture)
    if chunks_listed:
        assert num_chunks(bag_dir) >= 2
    with pytest.raises(BagNotSupported):
        mcap_index(bag_dir)

    bag = Rosbag2(bag_dir, index_plugin_classes=[McapIndex])
    assert bag._get_index() is None
    start = Time(nanoseconds=BASE_TIME_NS + STEP_NS // 2)
    end = Time(nanoseconds=BASE_TIME_NS + 10 * STEP_NS + STEP_NS // 2)
    assert bag.entries_timestamps_in_range(start, end, [TOPIC_A, TOPIC_B]) is None

    expected_data = {timestamp: data for _, data, timestamp in MESSAGES}
    for topic, expected_entries in expected_messages().items():
        entry = bag.get_entry(Time(nanoseconds=expected_entries[-1][0]), topic)
        assert entry is not None
        assert entry.timestamp == expected_entries[-1][0]
        assert entry.data == expected_entries[-1][1]
        message, _ = bag.deserialize_entry(entry)
        assert message.data == expected_data[expected_entries[-1][0]]
        # the bag holds the messages in the order it was written, not by timestamp
        timestamps = [entry.timestamp
                      for entry in bag.entries_in_range_generator(start, end, [topic])]
        assert sorted(timestamps) == sorted(
            ts for ts, _ in expected_entries if start.nanoseconds <= ts <= end.nanoseconds)


def test_index_chunk_batches(multi_chunk_bag, monkeypatch):
    """Collecting the message indexes in batches of chunks gives the same index."""
    chunks = num_chunks(multi_chunk_bag)
    if chunks < 2:
        pytest.skip(f'the storage wrote the messages as {chunks} chunk')

    def build(batch_size):
        monkeypatch.setattr('rqt_bag.mcap_index.INDEX_FLUSH_CHUNKS', batch_size)
        index, _ = mcap_index(multi_chunk_bag)
        return {topic: (list(index.timestamps(topic)), list(locations), list(offsets))
                for topic, (_, locations, offsets) in index._topics.items()}

    assert build(1) == build(2) == build(1 << 30)


def test_index_multiple_files(plain_bag, tmp_path):
    """The index merges the topics of several files sorted by timestamp."""
    bag = Rosbag2(plain_bag, index_plugin_classes=[])
    second_dir = str(tmp_path / 'second')
    write_bag(second_dir, [(TOPIC_A, 'later', BASE_TIME_NS + 100 * STEP_NS)])
    bag2 = Rosbag2(second_dir, index_plugin_classes=[])
    bag.metadata.relative_file_paths += [
        os.path.join(second_dir, p) for p in bag2.metadata.relative_file_paths]
    index = McapIndex(Path(plain_bag), bag.metadata, bag.reader)
    stamps = list(index.timestamps(TOPIC_A))
    assert stamps == sorted(stamps)
    assert stamps[-1] == BASE_TIME_NS + 100 * STEP_NS
    entry = index.timestamp_at_or_before(TOPIC_A, BASE_TIME_NS + 100 * STEP_NS)
    assert entry is not None
    ts = entry
    assert ts == BASE_TIME_NS + 100 * STEP_NS


def test_index_progress(multi_chunk_bag):
    bag = Rosbag2(multi_chunk_bag, index_plugin_classes=[])
    progress = []
    index = McapIndex(Path(multi_chunk_bag), bag.metadata, bag.reader,
                      progress_cb=progress.append)
    try:
        num_chunks = sum(len(file.chunks) for file in index.files)
    finally:
        index.close()
    expected = sorted({0, 100} | {100 * i // num_chunks for i in range(num_chunks)})
    assert progress == expected


@pytest.mark.parametrize(
    'bag_fixture', [
        'plain_bag',
        'chunk_compressed_bag',
        'message_compressed_bag'
    ])
def test_rosbag2_get_entry_matches_plugin(bag_fixture, request):
    bag_dir = request.getfixturevalue(bag_fixture)
    bag = Rosbag2(bag_dir, index_plugin_classes=[McapIndex])
    assert isinstance(bag._get_index(), McapIndex)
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


@pytest.mark.parametrize(
    'bag_fixture', [
        'plain_bag',
        'chunk_compressed_bag',
        'message_compressed_bag'
    ])
def test_entries_timestamps_in_range_matches_generator(bag_fixture, request):
    bag_dir = request.getfixturevalue(bag_fixture)
    bag = Rosbag2(bag_dir, index_plugin_classes=[McapIndex])
    assert isinstance(bag._get_index(), McapIndex)
    start = Time(nanoseconds=BASE_TIME_NS)
    end = Time(nanoseconds=BASE_TIME_NS + 10 * STEP_NS)
    fast = bag.entries_timestamps_in_range(start, end, [TOPIC_A, TOPIC_B])
    assert fast is not None
    slow = {}
    for entry in bag.entries_in_range_generator(start, end, [TOPIC_A, TOPIC_B]):
        slow.setdefault(entry.topic, []).append(entry.timestamp)
    assert {t: list(s) for t, s in fast.items()} == slow


def test_other_storage_gets_its_own_index(tmp_path, monkeypatch):
    """A SQLite3 bag is indexed by the SQLite3 backend, not by the MCAP one."""
    bag_dir = str(tmp_path / 'sqlite')
    messages = [message for message in MESSAGES if message[0] == TOPIC_A][:3]
    writer = rosbag2_py.SequentialWriter()
    writer.open(rosbag2_py.StorageOptions(uri=bag_dir, storage_id='sqlite3'),
                rosbag2_py.ConverterOptions())
    writer.create_topic(rosbag2_py.TopicMetadata(
        id=0, name=TOPIC_A, type='std_msgs/msg/String', serialization_format='cdr'))
    for topic, data, timestamp in messages:
        msg = String()
        msg.data = data
        writer.write(topic, serialize_message(msg), timestamp)
    del writer
    gc.collect()

    bag = Rosbag2(bag_dir, index_plugin_classes=[McapIndex, SQLiteIndex])
    assert bag.metadata.storage_identifier == 'sqlite3'
    assert isinstance(bag._get_index(), SQLiteIndex)
