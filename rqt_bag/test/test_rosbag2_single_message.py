# Copyright (c) 2026, Open Source Robotics Foundation, Inc.
# All rights reserved.
#
# Redistribution and use in source and binary forms, with or without
# modification, are permitted provided that the following conditions
# are met:
#
#   * Redistributions of source code must retain the above copyright
#     notice, this list of conditions and the following disclaimer.
#   * Redistributions in binary form must reproduce the above
#     copyright notice, this list of conditions and the following
#     disclaimer in the documentation and/or other materials provided
#     with the distribution.
#   * Neither the name of the copyright holder nor the names of its
#     contributors may be used to endorse or promote products derived
#     from this software without specific prior written permission.
#
# THIS SOFTWARE IS PROVIDED BY THE COPYRIGHT HOLDERS AND CONTRIBUTORS
# "AS IS" AND ANY EXPRESS OR IMPLIED WARRANTIES, INCLUDING, BUT NOT
# LIMITED TO, THE IMPLIED WARRANTIES OF MERCHANTABILITY AND FITNESS
# FOR A PARTICULAR PURPOSE ARE DISCLAIMED. IN NO EVENT SHALL THE
# COPYRIGHT HOLDER OR CONTRIBUTORS BE LIABLE FOR ANY DIRECT, INDIRECT,
# INCIDENTAL, SPECIAL, EXEMPLARY, OR CONSEQUENTIAL DAMAGES (INCLUDING,
# BUT NOT LIMITED TO, PROCUREMENT OF SUBSTITUTE GOODS OR SERVICES;
# LOSS OF USE, DATA, OR PROFITS; OR BUSINESS INTERRUPTION) HOWEVER
# CAUSED AND ON ANY THEORY OF LIABILITY, WHETHER IN CONTRACT, STRICT
# LIABILITY, OR TORT (INCLUDING NEGLIGENCE OR OTHERWISE) ARISING IN
# ANY WAY OUT OF THE USE OF THIS SOFTWARE, EVEN IF ADVISED OF THE
# POSSIBILITY OF SUCH DAMAGE.

import gc

import pytest
from rclpy.serialization import serialize_message
from rclpy.time import Time

import rosbag2_py

from rqt_bag import bag_helper
from rqt_bag.rosbag2 import Rosbag2
from std_msgs.msg import String

TOPIC = '/chatter'
BASE_TIME_NS = 1_700_000_000_000_000_000  # 2023-11-14T22:13:20Z


def write_bag(bag_dir, timestamps):
    writer = rosbag2_py.SequentialWriter()
    writer.open(rosbag2_py.StorageOptions(uri=bag_dir, storage_id='mcap'),
                rosbag2_py.ConverterOptions())
    writer.create_topic(rosbag2_py.TopicMetadata(
        id=0, name=TOPIC, type='std_msgs/msg/String', serialization_format='cdr'))
    for timestamp in timestamps:
        writer.write(TOPIC, serialize_message(String(data='hello')), timestamp)
    # The writer only finalizes the bag (writes metadata.yaml) when it is destroyed.
    del writer
    gc.collect()
    return bag_dir


@pytest.mark.parametrize('num_messages', [1, 3])
def test_reads_bag_of_zero_duration_with_progress(tmp_path, num_messages):
    # A bag with a single message, or whose messages share a timestamp, lasts 0 seconds.
    bag = Rosbag2(write_bag(str(tmp_path / 'bag'), [BASE_TIME_NS] * num_messages))
    progress = []

    entries = list(bag.entries_in_range_generator(
        Time(nanoseconds=0), Time(nanoseconds=2 * BASE_TIME_NS), TOPIC,
        progress_cb=progress.append))

    assert len(entries) == num_messages
    assert progress[-1] == 100


def test_reads_range_estimated_to_have_no_entries_with_progress(tmp_path):
    # Two messages a day apart: a range of 1 s is estimated to hold 0 entries.
    day_ns = 24 * 3600 * 1_000_000_000
    bag = Rosbag2(write_bag(str(tmp_path / 'bag'), [BASE_TIME_NS, BASE_TIME_NS + day_ns]))
    progress = []

    entries = list(bag.entries_in_range_generator(
        Time(nanoseconds=BASE_TIME_NS), Time(nanoseconds=BASE_TIME_NS + 1_000_000_000),
        TOPIC, progress_cb=progress.append))

    assert len(entries) == 1
    assert progress[-1] == 100


def test_progress_percent():
    assert bag_helper.progress_percent(0, 10) == 0
    assert bag_helper.progress_percent(5, 10) == 50
    assert bag_helper.progress_percent(10, 10) == 100
    # The estimation may be too low
    assert bag_helper.progress_percent(15, 10) == 100
    assert bag_helper.progress_percent(1, 0) == 100
