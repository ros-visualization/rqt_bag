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

from decimal import Decimal
from math import asin, atan2
from typing import Tuple


def to_sec(t):
    """
    Convert an rclpy.time.Time or rclpy.duration.Duration to a float representing seconds.

    @param t:
    @type  t: rclpy.time.Time or rclpy.duration.Duration:
    @return: result
    @rtype:  float
    """
    # 1e-9 is not exactly 1e-9 if using floating point, so doing this math with floats is imprecise
    result = Decimal(t.nanoseconds) * Decimal('1e-9')
    return float(result)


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
