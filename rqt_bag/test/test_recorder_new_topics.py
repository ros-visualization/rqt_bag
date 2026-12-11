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

import time
from types import SimpleNamespace

from rclpy.qos import QoSProfile
import rosbag2_py
from rqt_bag.recorder import Recorder
from std_msgs.msg import String


class FakeNode:
    """A node whose topics are set by the test, and which never talks to ROS."""

    def __init__(self, topics=None):
        self.topics = dict(topics or {})  # topic name -> type name
        self.callbacks = {}  # topic name -> subscription callback

    def get_topic_names_and_types(self):
        return [(name, [type_name]) for name, type_name in self.topics.items()]

    def get_publishers_info_by_topic(self, topic):
        return [SimpleNamespace(qos_profile=QoSProfile(depth=10))]

    def create_subscription(self, msg_type, topic, callback, qos_profile):
        self.callbacks[topic] = callback
        return object()

    def destroy_subscription(self, *args):
        pass


def wait_for(condition, timeout=5.0):
    deadline = time.monotonic() + timeout
    while not condition() and time.monotonic() < deadline:
        time.sleep(0.01)
    return condition()


def read_messages_per_topic(bag_path):
    reader = rosbag2_py.SequentialReader()
    reader.open(rosbag2_py.StorageOptions(uri=bag_path), rosbag2_py.ConverterOptions())
    return {t_info.topic_metadata.name: t_info.message_count
            for t_info in reader.get_metadata().topics_with_message_count}


def test_records_topic_that_appears_after_recording_started(tmp_path):
    bag_path = str(tmp_path / 'bag')
    node = FakeNode({'/first': 'std_msgs/msg/String'})
    recorder = Recorder(node, bag_path, topics=['/first'], master_check_interval=0.05)
    recorded = []
    recorder.add_listener(lambda topic, msg, t: recorded.append(topic))
    recorder.start()
    try:
        assert wait_for(lambda: '/first' in node.callbacks)
        node.callbacks['/first'](String(data='a'))

        # A publisher on a new topic shows up while recording
        node.topics['/second'] = 'std_msgs/msg/String'
        assert wait_for(lambda: '/second' in node.callbacks)
        assert recorder._bag.get_topic_type('/second') == 'std_msgs/msg/String'
        node.callbacks['/second'](String(data='b'))

        # Recording carries on for all topics afterwards
        node.callbacks['/first'](String(data='c'))
        assert wait_for(lambda: len(recorded) == 3)
    finally:
        recorder.stop()
        recorder._master_check_thread.join(5.0)
        recorder._write_thread.join(5.0)

    assert recorded == ['/first', '/second', '/first']
    assert read_messages_per_topic(bag_path) == {'/first': 2, '/second': 1}
