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
from rqt_bag.recorder import Recorder
from std_msgs.msg import String


class FakeNode:
    """A node with the Node.destroy_subscription() signature, which never talks to ROS."""

    def __init__(self, topics):
        self.topics = topics  # topic name -> type name
        self.subscriptions = {}  # subscription -> topic name
        self.callbacks = {}  # topic name -> subscription callback

    def get_topic_names_and_types(self):
        return [(name, [type_name]) for name, type_name in self.topics.items()]

    def get_publishers_info_by_topic(self, topic):
        return [SimpleNamespace(qos_profile=QoSProfile(depth=10))]

    def create_subscription(self, msg_type, topic, callback, qos_profile):
        subscription = object()
        self.subscriptions[subscription] = topic
        self.callbacks[topic] = callback
        return subscription

    def destroy_subscription(self, subscription):
        del self.subscriptions[subscription]


def wait_for(condition, timeout=5.0):
    deadline = time.monotonic() + timeout
    while not condition() and time.monotonic() < deadline:
        time.sleep(0.01)
    return condition()


def make_recorder(tmp_path, node, **kwargs):
    return Recorder(node, str(tmp_path / 'bag'), topics=list(node.topics),
                    master_check_interval=0.05, **kwargs)


def stop(recorder):
    recorder.stop()
    recorder._master_check_thread.join(5.0)
    recorder._write_thread.join(5.0)


def test_stop_destroys_the_subscriptions(tmp_path):
    node = FakeNode({'/a': 'std_msgs/msg/String', '/b': 'std_msgs/msg/String'})
    recorder = make_recorder(tmp_path, node)
    recorder.start()
    assert wait_for(lambda: len(node.subscriptions) == 2)

    stop(recorder)

    assert node.subscriptions == {}


def test_reaching_the_message_limit_destroys_the_subscription(tmp_path):
    node = FakeNode({'/a': 'std_msgs/msg/String'})
    recorder = make_recorder(tmp_path, node, limit=2)
    recorder.start()
    try:
        assert wait_for(lambda: '/a' in node.callbacks)
        for _ in range(3):
            node.callbacks['/a'](String())
        assert node.subscriptions == {}
    finally:
        stop(recorder)
