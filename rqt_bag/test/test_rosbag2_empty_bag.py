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

# SPDX-License-Identifier: BSD-3-Clause
# SPDX-FileCopyrightText: Open Robotics

import gc

from rclpy.serialization import serialize_message
from rclpy.time import Time

import rosbag2_py

from rqt_bag.rosbag2 import Rosbag2
from std_msgs.msg import String

TOPIC = '/chatter'
BASE_TIME_NS = 1_700_000_000_000_000_000  # 2023-11-14T22:13:20Z


def write_bag(bag_dir, num_messages):
    writer = rosbag2_py.SequentialWriter()
    writer.open(rosbag2_py.StorageOptions(uri=bag_dir, storage_id='mcap'),
                rosbag2_py.ConverterOptions())
    writer.create_topic(rosbag2_py.TopicMetadata(
        id=0, name=TOPIC, type='std_msgs/msg/String', serialization_format='cdr'))
    for i in range(num_messages):
        writer.write(TOPIC, serialize_message(String(data='hello')), BASE_TIME_NS + i)
    # The writer only finalizes the bag (writes metadata.yaml) when it is destroyed.
    del writer
    gc.collect()
    return bag_dir


def test_bag_without_messages_has_no_timestamps(tmp_path):
    # The metadata of such a bag starts at the maximum time, which is not a usable
    # timestamp: adding to it overflows.
    bag = Rosbag2(write_bag(str(tmp_path / 'bag'), num_messages=0))

    assert bag.get_topics() == [TOPIC]
    assert bag.get_earliest_timestamp() is None
    assert bag.get_latest_timestamp() is None


def test_bag_with_messages_has_timestamps(tmp_path):
    bag = Rosbag2(write_bag(str(tmp_path / 'bag'), num_messages=3))

    assert bag.get_earliest_timestamp() == Time(nanoseconds=BASE_TIME_NS)
    assert bag.get_latest_timestamp() == Time(nanoseconds=BASE_TIME_NS + 2)


def test_bag_being_recorded_has_timestamps_before_the_first_message(tmp_path):
    bag = Rosbag2(str(tmp_path / 'bag'), recording=True)

    assert bag.get_earliest_timestamp() is not None
    assert bag.get_latest_timestamp() == bag.get_earliest_timestamp()
