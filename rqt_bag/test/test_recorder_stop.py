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

import threading
from types import SimpleNamespace

from rclpy.qos import QoSProfile
from rqt_bag.recorder import Recorder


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


def call_with_timeout(function, timeout=5.0):
    """Call the function on another thread and return whether it finished in time."""
    thread = threading.Thread(target=function, daemon=True)
    thread.start()
    thread.join(timeout)
    return not thread.is_alive()


def test_stop_can_be_called_again_after_the_recorder_stopped(tmp_path):
    # Closing rqt_bag stops the recorder, also when the recording was stopped already.
    recorder = Recorder(FakeNode(), str(tmp_path / 'bag'), master_check_interval=0.05)
    recorder.start()

    assert call_with_timeout(recorder.stop)
    recorder._master_check_thread.join(5.0)
    recorder._write_thread.join(5.0)
    assert not recorder._master_check_thread.is_alive()
    assert not recorder._write_thread.is_alive()

    assert call_with_timeout(recorder.stop)
