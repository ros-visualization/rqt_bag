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

"""ZSTD decompression shim (uses python3-zstandard if available, falls back to libzstd1)."""

from __future__ import annotations

from typing import Callable

_ZSTD_MAGIC = b'\x28\xb5\x2f\xfd'

# The codec found by _import_zstd(), or the reason why there is none. Both are
# computed once: _DECOMPRESS stays None while the search has not been run yet or
# when it failed, and _UNAVAILABLE_REASON is not None only when it failed.
_DECOMPRESS: Callable[[bytes, int | None], bytes] | None = None
_UNAVAILABLE_REASON: str | None = None


class ZstdError(Exception):
    pass


def has_zstd() -> bool:
    """Return true if ZSTD decompression is available."""
    try:
        _import_zstd()
    except ZstdError:
        return False
    return _DECOMPRESS is not None


def is_zstd_compressed(data: bytes) -> bool:
    """Return true if the given data is ZSTD-compressed."""
    return data[:len(_ZSTD_MAGIC)] == _ZSTD_MAGIC


def unavailable_reason() -> str:
    """Return why no ZSTD codec was found, or an empty string if there is one."""
    try:
        _import_zstd()
    except ZstdError as e:
        return str(e)
    return ''


def _import_zstd():
    """Import the ZSTD decompression library, first the Python lib and then libzstd1."""
    global _DECOMPRESS, _UNAVAILABLE_REASON

    if _DECOMPRESS is not None or _UNAVAILABLE_REASON is not None:
        # Already searched, successfully or not: doing it again would pay for a
        # failed import and a failed dlopen for every message of the bag.
        if _UNAVAILABLE_REASON is not None:
            raise ZstdError(_UNAVAILABLE_REASON)
        return

    try:
        from zstandard import ZstdDecompressor, ZstdError as ZstandardZstdError

        decompressor = ZstdDecompressor()

        def decompress_with_zstandard(data: bytes, uncompressed_size: int | None = None) -> bytes:
            try:
                return decompressor.decompress(data, max_output_size=uncompressed_size or 0)
            except ZstandardZstdError as e:
                raise ZstdError(f'zstandard decompression failed: {e}') from e

        _DECOMPRESS = decompress_with_zstandard
        return
    except Exception as e:
        reason = f'zstandard module unavailable: {e}'

    try:
        import ctypes
        import ctypes.util

        ZSTD_CONTENTSIZE_ERROR = 0xFFFFFFFFFFFFFFFE
        ZSTD_CONTENTSIZE_UNKNOWN = 0xFFFFFFFFFFFFFFFF

        def _load_libzstd() -> ctypes.CDLL | None:
            for name in ('libzstd.so.1', 'libzstd.so', 'zstd.dll', 'libzstd.dylib'):
                try:
                    return ctypes.CDLL(name)
                except OSError:
                    continue
            path = ctypes.util.find_library('zstd')
            return ctypes.CDLL(path) if path else None

        libzstd = _load_libzstd()
        if libzstd is None:
            raise OSError('libzstd not found')

        libzstd.ZSTD_getFrameContentSize.restype = ctypes.c_ulonglong
        libzstd.ZSTD_getFrameContentSize.argtypes = [ctypes.c_char_p, ctypes.c_size_t]
        libzstd.ZSTD_decompress.restype = ctypes.c_size_t
        libzstd.ZSTD_decompress.argtypes = \
            [ctypes.c_char_p, ctypes.c_size_t, ctypes.c_char_p, ctypes.c_size_t]
        libzstd.ZSTD_isError.restype = ctypes.c_uint
        libzstd.ZSTD_isError.argtypes = [ctypes.c_size_t]
        libzstd.ZSTD_getErrorName.restype = ctypes.c_char_p
        libzstd.ZSTD_getErrorName.argtypes = [ctypes.c_size_t]

        def decompress_with_libzstd(data: bytes, content_size: int | None = None) -> bytes:
            """Decompress a zstd frame that declares its content size."""
            if content_size is None:
                content_size = libzstd.ZSTD_getFrameContentSize(data, len(data))
                if content_size in (ZSTD_CONTENTSIZE_ERROR, ZSTD_CONTENTSIZE_UNKNOWN):
                    raise ZstdError('zstd frame without content size')
            if content_size == 0:
                return b''
            dst = ctypes.create_string_buffer(int(content_size))
            written = libzstd.ZSTD_decompress(dst, len(dst), data, len(data))
            if libzstd.ZSTD_isError(written):
                e = libzstd.ZSTD_getErrorName(written).decode()
                raise ZstdError(f'zstd decompression failed: {e}')
            return dst.raw[:written]
        _DECOMPRESS = decompress_with_libzstd
    except (OSError, AttributeError) as e:
        # OSError: no loadable libzstd.  AttributeError: a libzstd without the
        # expected symbols.
        _UNAVAILABLE_REASON = f'{reason}, libzstd unavailable: {e}'
        raise ZstdError(_UNAVAILABLE_REASON) from e


def decompress(data: bytes, uncompressed_size: int | None = None) -> bytes:
    """Decompress a ZSTD-compressed frame."""
    _import_zstd()
    try:
        return _DECOMPRESS(data, uncompressed_size)
    except ZstdError:
        raise
    except Exception as e:
        raise ZstdError(f'zstd decompression failed: {e}') from e
