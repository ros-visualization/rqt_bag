# Copyright (c) 2012, Willow Garage, Inc.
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
#    * Neither the name of the Willow Garage nor the names of its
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

"""Helper functions for bag files and timestamps."""

from __future__ import annotations

from math import asin, atan2
from typing import Iterable, Sequence, Tuple

from rclpy.constants import S_TO_NS
from rclpy.duration import Duration
from rclpy.time import Time


def to_sec(t: Time | Duration) -> float:
    """Convert an rclpy.time.Time or rclpy.duration.Duration to a float representing seconds.

    @param t: The Time or Duration to convert
    @return: the closest float that represents the time in seconds
    """
    # According to PEP 238, this kind of int/int true division does not lose precision
    # Also, in Python 3, int / int results in a float
    return t.nanoseconds / S_TO_NS


def nsec_to_sec(t: int) -> float:
    """
    Convert nanoseconds to a float representing seconds.

    @param t: The nanoseconds to convert
    @return: the closest float that represents the time in seconds
    """
    # According to PEP 238, this kind of int/int true division does not lose precision
    # Also, in Python 3, int / int results in a float
    return t / S_TO_NS


def nsec_sequence_to_sec(ts: Iterable[int]) -> Sequence[float]:
    """
    Convert nanoseconds to a float representing seconds.

    @param ts: A sequence of nanoseconds to convert
    @return: list of the closest floats that represent the times in seconds
    """
    # According to PEP 238, this kind of int/int true division does not lose precision
    # Also, in Python 3, int / int results in a float
    return [t / S_TO_NS for t in ts]


def progress_percent(num_entries: int, estimated_num_entries: int) -> int:
    """
    Get how much of an estimated number of entries has been processed.

    :param num_entries: number of entries processed so far
    :param estimated_num_entries: estimated total number of entries, which may be too low
    :returns: progress in percent, between 0 and 100
    """
    if estimated_num_entries <= 0:
        return 100
    return min(100, int(100.0 * num_entries / estimated_num_entries))


def rpy_from_quaternion(x: float, y: float, z: float, w: float) -> Tuple[float, float, float]:
    """
    Convert quaternion to roll, pitch, yaw.

    :param x: x component of quaternion
    :param y: y component of quaternion
    :param z: z component of quaternion
    :param w: w component of quaternion
    :returns: roll, pitch, yaw in radians
    """
    sr_cp = 2 * (w * x + y * z)
    cr_cp = 1 - 2 * (x * x + y * y)
    roll = atan2(sr_cp, cr_cp)

    sp = 2 * (w * y - z * x)
    pitch = asin(sp)

    sy_cp = 2 * (w * z + x * y)
    cy_cp = 1 - 2 * (y * y + z * z)
    yaw = atan2(sy_cp, cy_cp)

    return roll, pitch, yaw
