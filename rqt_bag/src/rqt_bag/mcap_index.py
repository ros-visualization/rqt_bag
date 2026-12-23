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

from __future__ import annotations

from dataclasses import dataclass
from enum import IntEnum, unique
import os
from pathlib import Path
import struct
import sys
import threading
from typing import Callable, Iterator, SupportsInt, Tuple, Union

from rosbag2_py import BagMetadata

from rqt_bag._compat import override
from rqt_bag.bag_index import (
    array_from_bytes, ArrayBackedIndex, ArrayBackedIndexFile, BagIndex, BagIndexError,
    BagIndexPlugin, BagNotSupported, LOCATION_BITS, MAX_LOCATIONS_PER_FILE, MessageIndexArrayData)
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
# low half (see rqt_bag.bag_index.MessageIndexArrayData). No real bag comes near
# these limits, but packing a bigger index than that would silently read messages
# of another chunk. The limit for the number of files of a bag is the one of the
# packing, and ArrayBackedIndex checks it.
MAX_CHUNKS_PER_FILE = MAX_LOCATIONS_PER_FILE - 1

UnpackFromIntType = Union[
    Callable[[bytes, int], Tuple[int, ...]], Callable[[bytes], Tuple[int, ...]]]
_UNPACK_U16: UnpackFromIntType = struct.Struct('<H').unpack_from
_UNPACK_U32: UnpackFromIntType = struct.Struct('<I').unpack_from
_UNPACK_U64: UnpackFromIntType = struct.Struct('<Q').unpack_from
_PACK_I64: Callable[[int], bytes] = struct.Struct('<q').pack

# The threads that read messages share the descriptor of every file (see
# rqt_bag.bag_index.BagIndex), and reading at an offset, without moving the file
# position, is what keeps them from reading at the position another one sought to.
# os.pread() does that and is POSIX-only, so it is looked up once here and
# emulated where it is missing, see :meth:`_McapFile._pread`.
_PREAD = getattr(os, 'pread', None)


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


class _McapFile(ArrayBackedIndexFile):
    """Parses the index structures of a single MCAP file and reads messages on demand."""

    def __init__(self, path: Path):
        self.path: Path = path
        flags = os.O_RDONLY
        # Windows need O_BINARY, too
        if hasattr(os, 'O_BINARY'):
            flags |= os.O_BINARY
        self.fd: int = os.open(path, flags)
        self.file_size: int = os.fstat(self.fd).st_size
        self._chunk_cache: dict[int, bytes] = {}
        self._chunk_cache_order: list[int] = []
        self._chunk_cache_lock = threading.Lock()
        self._read_lock = threading.Lock()
        self._bytes_read: int = 0
        self._num_read_ops: int = 0
        self._bytes_read_reported: int = 0
        self._num_read_ops_reported: int = 0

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

    def take_read_stats(self) -> tuple[int, int]:
        """Return what was read since this was called last, and remember that it was."""
        with self._chunk_cache_lock:
            stats = (self._bytes_read - self._bytes_read_reported,
                     self._num_read_ops - self._num_read_ops_reported)
            self._bytes_read_reported = self._bytes_read
            self._num_read_ops_reported = self._num_read_ops
        return stats

    @property
    @override
    def progress_weight(self) -> float:
        # reading the message indexes walks one record per chunk
        return float(len(self.chunks))

    @override
    def close(self) -> None:
        if self.fd >= 0:
            os.close(self.fd)
            self.fd = -1
        with self._chunk_cache_lock:
            self._chunk_cache.clear()
            del self._chunk_cache_order[:]

    def _pread(self, offset: int, size: int) -> bytes:
        """
        Read ``size`` bytes at ``offset`` without moving the position of the file.

        :return: the bytes read, fewer than asked for only at the end of the file
        """
        if _PREAD is not None:
            return _PREAD(self.fd, size, offset)
        # Without os.pread() the seek and the read are only one operation as long
        # as no other thread seeks in here, and a read may come back short even
        # though the file has the rest of what was asked for left.
        with self._read_lock:
            os.lseek(self.fd, offset, os.SEEK_SET)
            data = bytearray()
            while len(data) < size:
                chunk = os.read(self.fd, size - len(data))
                if not chunk:
                    break
                data += chunk
            return bytes(data)

    def _read_at(self, offset: int, size: int) -> bytes:
        data = self._pread(offset, size)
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

        if max_data_offset is not None and offset + size + length > max_data_offset:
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

    @override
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
        location_base = file_index << LOCATION_BITS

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
        uncompressed_size = _UNPACK_U64(header, offset)[0]
        offset += 8
        offset += 4  # CRC of the uncompressed records
        compression, offset = _UNPACK_STRING(header, offset, 8)
        _, offset, records = self._read_sized_buffer(
            chunk.start + offset, max_data_offset=chunk.start + chunk.length)
        if compression.lower() == 'zstd' and is_zstd_compressed(records) and has_zstd():
            try:
                records = decompress(records, uncompressed_size)
            except ZstdError as e:
                raise McapIndexError(f'{self.path}: error decompressing chunk: {e}') from e
            if len(records) != uncompressed_size:
                raise McapIndexError(f'{self.path}: decompressed chunk size {len(records)} '
                                     f'does not match uncompressed size {uncompressed_size}')
        elif compression not in ('', 'none'):
            raise McapIndexError(f'{self.path}: unsupported chunk compression {compression!r}')

        with self._chunk_cache_lock:
            self._chunk_cache[chunk_index] = records
            self._chunk_cache_order.append(chunk_index)
            while len(self._chunk_cache_order) > CHUNK_CACHE_SIZE:
                self._chunk_cache.pop(self._chunk_cache_order.pop(0), None)
        return records

    @override
    def read_message(self, location: int, offset: int) -> bytes:
        """
        Return the payload of a message of this file.

        :param location: the index of the chunk the message is in
        :param offset: the offset of the message record within that chunk
        """
        records = self._read_chunk_records(location)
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


class McapIndex(ArrayBackedIndex[_McapFile]):
    """
    Combined message index of all MCAP files of one bag, keyed by topic.

    For every topic it keeps three parallel arrays: message timestamps,
    per-message file/chunk references, and chunk-relative message offsets.
    Positions used by the :class:`~rqt_bag.bag_index.BagIndex` queries are
    indices into those arrays.
    """

    @override
    def _open_file(self, path: Path) -> _McapFile:
        return _McapFile(path)

    @override
    def _file_opened(self, file: _McapFile) -> None:
        if not file.chunks:
            # the chunks of such a file are not pointed at by the summary, so
            # there is no message index to read at all
            raise BagNotSupported('MCAP file without chunks, cannot use index')

    @staticmethod
    @override
    def _get_relevant_paths(bag_metadata: BagMetadata) -> list[str]:
        return [p for p in bag_metadata.relative_file_paths if p.endswith('.mcap')]

    @staticmethod
    @override
    def is_bag_supported(bag_path: Path, bag_metadata: BagMetadata) -> bool:
        if bag_metadata.storage_identifier.lower() != 'mcap':
            return False
        return len(McapIndex._get_relevant_paths(bag_metadata)) > 0

    @override
    def _log_phase(self, phase: ArrayBackedIndex.LoadPhase, seconds: float) -> None:
        if phase == ArrayBackedIndex.LoadPhase.OPEN:
            bytes_read = 0
            num_read_ops = 0
            for file in self.files:
                file_bytes, file_ops = file.take_read_stats()
                bytes_read += file_bytes
                num_read_ops += file_ops
            self._logger.debug(
                f'Read {_human_readable_size(bytes_read)} @ '
                f'{_human_readable_size(bytes_read / seconds if seconds else 0.0)}/s in '
                f'{num_read_ops} reads to parse MCAP summaries and chunk indexes.')
            self._logger.debug(
                f'Opened {len(self.files)} MCAP files with '
                f'{sum(len(f.chunks) for f in self.files)} chunks in {seconds:.3f} s.')
            # super() call is intentionally left out to avoid double logging
        elif phase == ArrayBackedIndex.LoadPhase.INDEX_PARSE:
            bytes_read = 0
            num_read_ops = 0
            for file in self.files:
                file_bytes, file_ops = file.take_read_stats()
                bytes_read += file_bytes
                num_read_ops += file_ops
            self._logger.debug(
                f'Read {_human_readable_size(bytes_read)} @ '
                f'{_human_readable_size(bytes_read / seconds if seconds else 0.0)}/s in '
                f'{num_read_ops} reads to parse message indexes.')
            super()._log_phase(phase, seconds)
        else:
            super()._log_phase(phase, seconds)


class McapIndexPlugin(BagIndexPlugin):
    """Plugin for indexing MCAP files."""

    @override
    def get_plugin_class(self) -> type[BagIndex]:
        return McapIndex
