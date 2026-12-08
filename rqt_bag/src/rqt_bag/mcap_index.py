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
MCAP implementation of the :class:`~rqt_bag.bag_index.BagIndex` interface.

Reading the message timestamps of an MCAP bag through the rosbag2 storage
plugin decompresses and copies the full message payloads of the bag, which
can take minutes for large bags. The MCAP format already stores a compact
message index (a small fraction of the file size) with the timestamp and
location of every message, and this module parses that index directly:

* the footer and summary section are parsed for the chunk table and the
  topic (channel) list,
* the message index records attached to every chunk are parsed into arrays
  of timestamps and message locations per topic, sorted by timestamp,
* individual messages are read on demand by seeking into the chunk that
  contains them and decompressing only that chunk.

This module deliberately implements only the small subset of MCAP that
rosbag2 writes; anything unexpected raises, and the caller is expected to
fall back to the regular storage plugin reader.
"""

from array import array
from dataclasses import dataclass
from enum import IntEnum, unique
import os
from pathlib import Path
import struct
import sys
import threading
import time
from typing import Callable, Iterator, override, Sequence, SupportsInt

from rclpy import logging
from rosbag2_py import BagMetadata
from rqt_bag.bag_index import (
    array_from_bytes, BagIndex, BagIndexError, BagIndexPlugin, BagNotSupported, BagReader,
    MessageIndexArrayData, sorted_topic_index)
from rqt_bag.zstd import (
    decompress, has_zstd, is_zstd_compressed, unavailable_reason, ZstdError)

MCAP_MAGIC = b'\x89MCAP0\r\n'

# MCAP stores values in little-endian byte order.
_SWAP_BYTES = sys.byteorder != 'little'


# https://github.com/foxglove/mcap/blob/main/python/mcap/mcap/opcode.py
@unique
class Opcode(IntEnum):
    ATTACHMENT = 0x09
    ATTACHMENT_INDEX = 0x0A
    CHANNEL = 0x04
    CHUNK = 0x06
    CHUNK_INDEX = 0x08
    DATA_END = 0x0F
    FOOTER = 0x02
    HEADER = 0x01
    MESSAGE = 0x05
    MESSAGE_INDEX = 0x07
    METADATA = 0x0C
    METADATA_INDEX = 0x0D
    SCHEMA = 0x03
    STATISTICS = 0x0B
    SUMMARY_OFFSET = 0x0E


# Number of decompressed chunks kept in memory. Playback reads messages
# sequentially from one chunk at a time, so a small cache is enough.
CHUNK_CACHE_SIZE = 4

# Size of the blocks record ranges are read in. Ranges of records hold one small
# record per chunk of the bag, so reading them record by record would mean one
# system call per chunk.
RECORD_BLOCK_SIZE = 4 * 1024 * 1024

# Number of chunks whose message indexes are parsed before the collected entries
# are converted into arrays. This only bounds the memory the intermediate
# entries need, the parsed result does not depend on it.
INDEX_FLUSH_CHUNKS = 4096

# The location of a message is packed into a single 64 bit integer: the index of
# the file in the bag in its high half, the index of the chunk in the file in its
# low half (see McapIndex._message_at). No real bag comes near these limits, but
# packing a bigger index than that would silently read messages of another chunk.
MAX_CHUNKS_PER_FILE = 0xFFFFFFFF
MAX_FILES_PER_BAG = 0xFFFFFFFF

UnpackFromIntType = Callable[[bytes, int], tuple[int, ...]] | Callable[[bytes], tuple[int, ...]]
_UNPACK_U16: UnpackFromIntType = struct.Struct('<H').unpack_from
_UNPACK_U32: UnpackFromIntType = struct.Struct('<I').unpack_from
_UNPACK_U64: UnpackFromIntType = struct.Struct('<Q').unpack_from
_PACK_I64: Callable[[int], bytes] = struct.Struct('<q').pack


def _UNPACK_STRING(data: bytes, offset: int = 0, max_len: int | None = None) -> tuple[str, int]:
    length = _UNPACK_U32(data, offset)[0]
    if max_len is not None and length > max_len:
        raise McapIndexError(f'Invalid string length {length} at offset {offset}')
    offset += 4
    return str(data[offset:offset + length], 'utf-8'), offset + length


class McapIndexError(BagIndexError):
    """Raised when a file does not contain the MCAP structures this module expects."""


@dataclass
class _Chunk:
    """A chunk record from the summary section plus its message index location."""

    start: int
    length: int
    message_index_start: int | None
    message_index_length: int


class _McapFile:
    """Parses the index structures of a single MCAP file and reads messages on demand."""

    def __init__(self, path: Path):
        self.path: Path = path
        self.fd: int = os.open(path, os.O_RDONLY)
        self.file_size: int = os.fstat(self.fd).st_size
        self._chunk_cache: dict[int, bytes] = {}
        self._chunk_cache_order: list[int] = []
        self._chunk_cache_lock = threading.Lock()
        self._bytes_read: int = 0
        self._num_read_ops: int = 0

        try:
            self.chunks, self.channels = self._parse_summary()
        except Exception:
            self.close()
            raise

    @property
    def bytes_read(self):
        return self._bytes_read

    @property
    def num_read_ops(self):
        return self._num_read_ops

    def close(self) -> None:
        if self.fd >= 0:
            os.close(self.fd)
            self.fd = -1
        with self._chunk_cache_lock:
            self._chunk_cache.clear()
            del self._chunk_cache_order[:]

    def _read_at(self, offset: int, size: int) -> bytes:
        data = os.pread(self.fd, size, offset)
        self._bytes_read += len(data)
        self._num_read_ops += 1
        if len(data) != size:
            raise McapIndexError(
                f'{self.path}: unexpected end of file at offset {offset}')
        return data

    def _read_sized_buffer(
                self, offset: int, data: bytes | None = None, size_is_u32: bool = False,
                max_data_offset: int | None = None) \
            -> tuple[int, int, bytes]:
        size = 4 if size_is_u32 else 8
        if data is None:
            record_header = self._read_at(offset, size)
        else:
            record_header = data[offset:offset + size]

        if size_is_u32:
            length = _UNPACK_U32(record_header)[0]
        else:
            length = _UNPACK_U64(record_header)[0]

        if max_data_offset is not None and offset + length > max_data_offset:
            raise McapIndexError(f'{self.path}: record exceeds the maximum data offset')

        if data is None:
            out_data = self._read_at(offset + size, length)
        else:
            out_data = data[offset + size:offset + size + length]

        return length, offset + size + length, out_data

    def _read_record(self, offset: int, expected_opcode: Opcode | None = None,
                     data: bytes | None = None, max_data_offset: int | None = None) \
            -> tuple[Opcode, int, int, bytes]:
        if data is None:
            opcode = Opcode(self._read_at(offset, 1)[0])
        else:
            opcode = Opcode(data[offset])

        if expected_opcode is not None and opcode != expected_opcode:
            raise McapIndexError(f'{self.path}: unexpected opcode {opcode} at offset {offset}')

        length, offset, out_data = self._read_sized_buffer(
            offset + 1, data, max_data_offset=max_data_offset)

        return opcode, length, offset, out_data

    def _iter_records(self, start: int, end: int) -> Iterator[tuple[Opcode, bytes]]:
        """
        Yield the opcode and content of every record in [start, end).

        The range is read in large blocks rather than record by record, because
        it holds one small record per chunk of the bag.
        """
        pos = start
        while pos < end:
            block = self._read_at(pos, min(RECORD_BLOCK_SIZE, end - pos))
            offset = 0
            while offset + 9 <= len(block):
                length = _UNPACK_U64(block, offset + 1)[0]
                if length > len(block) - offset - 9:
                    break
                yield Opcode(block[offset]), block[offset + 9:offset + 9 + length]
                offset += 9 + length
            if offset == 0:
                # The first record of the range is larger than a whole block
                opcode, _, pos, data = self._read_record(pos, max_data_offset=end)
                yield opcode, data
            else:
                pos += offset

    def _parse_summary(self) -> tuple[list[_Chunk], dict[int, str]]:
        if self.file_size < len(MCAP_MAGIC) + 29 + len(MCAP_MAGIC):
            raise McapIndexError(f'{self.path}: file too small')
        if self._read_at(0, len(MCAP_MAGIC)) != MCAP_MAGIC or \
                self._read_at(self.file_size - len(MCAP_MAGIC), len(MCAP_MAGIC)) != MCAP_MAGIC:
            raise McapIndexError(f'{self.path}: not an MCAP file')

        opcode, length, _, footer = self._read_record(
            self.file_size - len(MCAP_MAGIC) - 29, Opcode.FOOTER,
            max_data_offset=self.file_size - len(MCAP_MAGIC))
        if length != 20:
            raise McapIndexError(f'{self.path}: invalid footer')
        summary_start, summary_offset_start = struct.unpack_from('<QQ', footer)
        if summary_start == 0:
            raise McapIndexError(f'{self.path}: file has no summary section')

        summary_end = summary_offset_start if summary_offset_start != 0 \
            else self.file_size - len(MCAP_MAGIC) - 29
        chunk_indexes: list[_Chunk] = []
        channels: dict[int, str] = {}
        # whether any chunk needs a codec this module does not have on its own
        needs_zstd = False
        for opcode, data in self._iter_records(summary_start, summary_end):
            if opcode == Opcode.CHUNK_INDEX:
                message_start, message_end, chunk_start, chunk_length = \
                    struct.unpack_from('<QQQQ', data, 0)
                offset = 32
                map_length = _UNPACK_U32(data, offset)[0]
                if map_length % 10 != 0:
                    raise McapIndexError(f'{self.path}: invalid chunk index offsets')
                # The message index records of a chunk follow one another, so the
                # region that holds them starts at the lowest of their offsets.
                offsets = struct.unpack('<' + 'HQ' * (map_length // 10),
                                        data[offset + 4:offset + 4 + map_length])[1::2]
                offset += 4 + map_length
                message_index_length = _UNPACK_U64(data, offset)[0]
                offset += 8
                compression, _ = _UNPACK_STRING(data, offset, max_len=len(data) - offset)
                if compression.lower() == 'zstd':
                    needs_zstd = True
                elif compression.lower() not in ('', 'none'):
                    raise McapIndexError(
                        f'{self.path}: unsupported chunk compression {compression!r}')
                if message_end < message_start or chunk_length == 0:
                    raise McapIndexError(f'{self.path}: invalid chunk index')
                chunk_indexes.append(
                    _Chunk(chunk_start, chunk_length, min(offsets) if offsets else None,
                           message_index_length))
            elif opcode == Opcode.CHANNEL:
                channel_id: int = _UNPACK_U16(data, 0)[0]
                channels[channel_id], _ = _UNPACK_STRING(data, 4)
        if needs_zstd and not has_zstd():
            raise McapIndexError(
                f'{self.path}: chunks are ZSTD compressed, {unavailable_reason()}')
        return chunk_indexes, channels

    def parse_message_indexes(self, file_index: int,
                              progress_cb: Callable[[int], None] | None = None) \
            -> dict[str, MessageIndexArrayData]:
        """
        Read the message index records of every chunk of the file.

        The entries are collected per topic as the raw (timestamp, offset) pairs
        of the message index records and converted to arrays per batch of chunks,
        so that the cost of parsing scales with the number of message index
        records of the file, and not with the number of messages it holds.

        :param file_index: index of this file in the bag, packed into the high
            bits of the returned locations
        :param progress_cb: callback to report progress to, if provided
        :return: the timestamps, locations (file and chunk of the message) and
            chunk-relative offsets of all messages of the file, per topic, in the
            order the message index records appear in the file
        :raises McapIndexError: if the file holds no valid message indexes
        """
        channels = self.channels
        unpack_u16 = _UNPACK_U16
        unpack_u32 = _UNPACK_U32
        unpack_u64 = _UNPACK_U64
        pack_i64 = _PACK_I64
        message_index_opcode = Opcode.MESSAGE_INDEX
        if len(self.chunks) > MAX_CHUNKS_PER_FILE:
            raise McapIndexError(f'{self.path}: too many chunks to index')
        # channel id -> the blocks of (timestamp, offset) pairs read so far, with
        # the location of their chunk and the number of messages in the block
        pending: dict[int, list[tuple[bytes, int, int]]] = {channel_id: []
                                                            for channel_id in channels}
        indexes: dict[str, MessageIndexArrayData] = {}
        location_base = file_index << 32

        def collect() -> None:
            """Append the collected entries of every channel to the topic arrays."""
            for channel_id, blocks in pending.items():
                if not blocks:
                    continue
                pairs = array_from_bytes(b''.join(block[0] for block in blocks))
                # one location per message, repeated for every message of a block
                locations = array_from_bytes(
                    b''.join(pack_i64(block[1]) * block[2] for block in blocks))
                if _SWAP_BYTES:
                    pairs.byteswap()
                    locations.byteswap()
                del blocks[:]
                topic = channels[channel_id]
                index = indexes.get(topic)
                if index is None:
                    indexes[topic] = pairs[0::2], locations, pairs[1::2]
                else:
                    index[0].extend(pairs[0::2])
                    index[1].extend(locations)
                    index[2].extend(pairs[1::2])

        prev_progress: int | None = None

        def _progress(progress: SupportsInt):
            if progress_cb is None:
                return
            nonlocal prev_progress
            progress_int = int(max(0, min(progress, 100)))
            if progress_int != prev_progress:
                progress_cb(progress_int)
                prev_progress = progress_int

        _progress(0)
        for chunk_index, chunk in enumerate(self.chunks):
            if chunk.message_index_start is None or chunk.message_index_length == 0:
                continue
            block = self._read_at(chunk.message_index_start, chunk.message_index_length)
            block_length = len(block)
            location = location_base + chunk_index
            pos = 0
            while pos < block_length:
                if block[pos] != message_index_opcode:
                    raise McapIndexError(f'{self.path}: unexpected opcode in message index')
                length = unpack_u64(block, pos + 1)[0]
                # Message index record: channel id, records length, then the
                # (timestamp, offset) pairs of the messages of that channel.
                record = pos + 9
                end = record + length
                map_length = unpack_u32(block, record + 2)[0]
                map_start = record + 6
                if map_length % 16 != 0 or map_start + map_length > end or end > block_length:
                    raise McapIndexError(f'{self.path}: invalid message index record')
                channel_id = unpack_u16(block, record)[0]
                blocks = pending.get(channel_id)
                if blocks is None:
                    raise McapIndexError(f'{self.path}: unknown channel {channel_id}')
                if map_length:
                    blocks.append(
                        (block[map_start:map_start + map_length], location, map_length // 16))
                pos = end
            if (chunk_index + 1) % INDEX_FLUSH_CHUNKS == 0:
                collect()
            _progress(100.0 * chunk_index / len(self.chunks))
        collect()
        _progress(100)
        return indexes

    def _read_chunk_records(self, chunk_index: int) -> bytes:
        """
        Return the (decompressed) records region of a chunk, caching recent chunks.

        :raises McapIndexError: if the chunk record is invalid
        """
        with self._chunk_cache_lock:
            records = self._chunk_cache.get(chunk_index)
        if records is not None:
            return records

        chunk = self.chunks[chunk_index]
        # Chunk record: opcode, length, message start/end times, uncompressed
        # size, CRC of the uncompressed records, compression string
        # (length-prefixed), records length, then the records themselves.
        header = self._read_at(chunk.start, 9 + 8 + 8 + 8 + 4 + 4 + 8 + 8)
        if Opcode(header[0]) != Opcode.CHUNK:
            raise McapIndexError(f'{self.path}: invalid chunk record')
        offset = 9 + 8 + 8
        offset += 8  # uncompressed size, validated below against the records
        offset += 4  # CRC of the uncompressed records
        compression, offset = _UNPACK_STRING(header, offset, 8)
        _, offset, records = self._read_sized_buffer(
            chunk.start + offset, max_data_offset=chunk.start + chunk.length)
        if compression == 'zstd' and is_zstd_compressed(records) and has_zstd():
            try:
                records = decompress(records)
            except ZstdError as e:
                raise McapIndexError(f'{self.path}: error decompressing chunk: {e}') from e
        elif compression not in ('', 'none'):
            raise McapIndexError(f'{self.path}: unsupported chunk compression {compression!r}')

        with self._chunk_cache_lock:
            self._chunk_cache[chunk_index] = records
            self._chunk_cache_order.append(chunk_index)
            while len(self._chunk_cache_order) > CHUNK_CACHE_SIZE:
                self._chunk_cache.pop(self._chunk_cache_order.pop(0), None)
        return records

    def read_message(self, chunk_index: int, offset: int) -> bytes:
        """Return the payload of the message at the given chunk-relative offset."""
        records = self._read_chunk_records(chunk_index)
        if offset + 9 + 22 > len(records):
            raise McapIndexError(f'{self.path}: message offset out of chunk bounds')
        if Opcode(records[offset]) != Opcode.MESSAGE:
            raise McapIndexError(f'{self.path}: message offset does not point at a message')
        length: int = _UNPACK_U64(records, offset + 1)[0]
        payload_start = offset + 9 + 22
        payload_end = payload_start + length - 22
        if payload_end > len(records) or payload_end < payload_start:
            raise McapIndexError(f'{self.path}: message length out of chunk bounds')
        payload = records[payload_start:payload_end]
        return payload


def _human_readable_size(size: float, decimal_places=2):
    for unit in ['B', 'KiB', 'MiB', 'GiB', 'TiB', 'PiB']:
        if size < 1024.0 or unit == 'PiB':
            break
        size /= 1024.0
    return f'{size:.{decimal_places}f} {unit}'


class McapIndex(BagIndex):
    """
    Combined message index of all MCAP files of one bag, keyed by topic.

    For every topic it keeps three parallel arrays: message timestamps,
    per-message file/chunk references, and chunk-relative message offsets.
    Positions used by the :class:`~rqt_bag.bag_index.BagIndex` queries are
    indices into those arrays.
    """

    def __init__(self,
                 bag_path: Path | str,
                 bag_metadata: BagMetadata,
                 bag_reader: BagReader,
                 progress_cb: Callable[[int], None] | None = None):
        super().__init__(bag_path, bag_metadata, bag_reader, progress_cb)

        self.__logger = logging.get_logger('rqt_bag.McapIndex')

        bytes_read_before = 0
        num_read_ops_before = 0

        # parent init raises BagNotSupported if not an MCAP bag, so we know paths is not empty
        paths = [self._bag_path.joinpath(path) for path in self._get_relevant_paths(bag_metadata)]
        if len(paths) > MAX_FILES_PER_BAG:
            raise BagNotSupported('too many files in the bag to index')
        t_summary = time.perf_counter()
        files: list[_McapFile] = []
        try:
            for path in paths:
                files.append(_McapFile(path))
        except BagNotSupported:
            for f in files:
                f.close()
            raise
        except Exception as e:
            for f in files:
                f.close()
            raise BagNotSupported(f'failed to read the summary section: {e}') from e
        t_indexes = time.perf_counter()

        bytes_read = sum(file.bytes_read for file in files) - bytes_read_before
        num_read_ops = sum(file.num_read_ops for file in files) - num_read_ops_before
        read_speed = bytes_read / (t_indexes - t_summary)

        if any(len(file.chunks) == 0 for file in files):
            for f in files:
                f.close()
            raise BagNotSupported('MCAP file without chunks, cannot use index')

        num_chunks = sum(len(file.chunks) for file in files)

        self.__logger.debug(f'Opened {len(files)} MCAP files with {num_chunks} chunks.')
        self.__logger.debug(
            f'Read {_human_readable_size(bytes_read)} @ '
            f'{_human_readable_size(read_speed)}/s in '
            f'{num_read_ops} reads to parse summaries.')

        bytes_read_before = bytes_read
        num_read_ops_before = num_read_ops

        prev_file_progress: float = 0.0
        topic_indexes: list[dict[str, MessageIndexArrayData]] = []
        num_indexed_messages: int = 0
        self._progress(0)
        try:
            for index, file in enumerate(files):
                file_progress_cb = None
                # num chunks is definitely > 0 based on the conditions above
                file_progress_increment = len(file.chunks) / float(num_chunks)
                if self._progress_cb is not None:
                    def file_progress_cb(progress: int):  # noqa: F811
                        nonlocal prev_file_progress
                        current_progress = prev_file_progress + progress * file_progress_increment
                        self._progress(current_progress)
                topic_index = file.parse_message_indexes(index, file_progress_cb)
                topic_indexes.append(topic_index)
                num_indexed_messages += sum(len(idx[0]) for idx in topic_index.values())
                if self._progress_cb is not None:
                    prev_file_progress += file_progress_increment * 100
            self._progress(100)

            # check that the index has at least as many items as the metadata say
            if num_indexed_messages < self._bag_metadata.message_count:
                raise BagNotSupported(f'index has {num_indexed_messages} messages, '
                                      f'which is fewer than '
                                      f'{self._bag_metadata.message_count} from metadata')

        except BagNotSupported:
            for f in files:
                f.close()
            self._progress(100)
            raise
        except Exception as e:
            for f in files:
                f.close()
            self._progress(100)
            raise BagNotSupported(f'failed to parse the message indexes: {e}') from e

        t_arrays = time.perf_counter()

        bytes_read = sum(file.bytes_read for file in files) - bytes_read_before
        num_read_ops = sum(file.num_read_ops for file in files) - num_read_ops_before
        read_speed = bytes_read / (t_arrays - t_indexes)

        self.__logger.debug(
            f'Read {_human_readable_size(bytes_read)} @ '
            f'{_human_readable_size(read_speed)}/s in '
            f'{num_read_ops} reads to parse message indexes.')

        self.files: list[_McapFile] = files
        self._stamps: dict[str, array[int]] = {}
        self._where: dict[str, array[int]] = {}
        self._offsets: dict[str, array[int]] = {}
        for topic in sorted({topic for index in topic_indexes for topic in index}):
            stamps, where, offsets = sorted_topic_index(
                [index[topic] for index in topic_indexes if topic in index])
            self._stamps[topic] = stamps
            self._where[topic] = where
            self._offsets[topic] = offsets
        t_end = time.perf_counter()

        self.__logger.debug(
            f'Indexed {sum(len(stamps) for stamps in self._stamps.values())} messages of '
            f'{len(self._stamps)} topics of {self._bag_path} in {t_end - t_summary:.3f} s '
            f'(summaries {t_indexes - t_summary:.3f} s, '
            f'message indexes {t_arrays - t_indexes:.3f} s, '
            f'arrays {t_end - t_arrays:.3f} s)')

    @staticmethod
    def _get_relevant_paths(bag_metadata: BagMetadata) -> list[str]:
        return [p for p in bag_metadata.relative_file_paths if p.endswith('.mcap')]

    @staticmethod
    @override
    def is_bag_supported(bag_path: Path, bag_metadata: BagMetadata) -> bool:
        if bag_metadata.storage_identifier.lower() != 'mcap':
            return False
        return len(McapIndex._get_relevant_paths(bag_metadata)) > 0

    @override
    def close(self) -> None:
        for f in self.files:
            f.close()

    @override
    def topics(self) -> list[str]:
        """Return the topics that hold at least one message in the indexed files."""
        return list(self._stamps.keys())

    @override
    def _timestamps(self, topic: str) -> Sequence[int]:
        return self._stamps.get(topic, ())

    @override
    def _message_at(self, topic: str, position: int) -> bytes:
        # undo the packing the message indexes were parsed into, see MAX_CHUNKS_PER_FILE
        where = self._where[topic][position]
        offset = self._offsets[topic][position]
        file_index = where >> 32
        chunk_index = where & 0xFFFFFFFF
        return self.files[file_index].read_message(chunk_index, offset)


class McapIndexPlugin(BagIndexPlugin):
    """Plugin for indexing MCAP files."""

    @override
    def get_plugin_class(self) -> type[BagIndex]:
        return McapIndex
