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

from types import SimpleNamespace

from rclpy.time import Time
from rqt_bag.bag_timeline import BagTimeline
from rqt_bag.timeline_frame import TimelineFrame


class FakeTimeline:
    """Runs BagTimeline's navigation over a fake timeline frame, without Qt."""

    navigate_start = BagTimeline.navigate_start
    navigate_end = BagTimeline.navigate_end

    def __init__(self, play_region):
        self._timeline_frame = SimpleNamespace(play_region=play_region, playhead=None)


class FakeTimelineFrame:
    """Runs TimelineFrame's view translation, without Qt."""

    translate_timeline_left = TimelineFrame.translate_timeline_left
    translate_timeline_right = TimelineFrame.translate_timeline_right
    _translate_timeline_by_fraction = TimelineFrame._translate_timeline_by_fraction

    def __init__(self, stamp_left, stamp_right):
        self._stamp_left = stamp_left
        self._stamp_right = stamp_right

    def translate_timeline(self, dstamp):
        self._stamp_left += dstamp
        self._stamp_right += dstamp


def test_go_to_beginning_and_end_without_bag_do_nothing():
    # The Home and End keys work also when no bag is loaded
    timeline = FakeTimeline(play_region=(None, None))
    timeline.navigate_start()
    timeline.navigate_end()
    assert timeline._timeline_frame.playhead is None


def test_go_to_beginning_and_end_move_the_playhead():
    start, end = Time(nanoseconds=10), Time(nanoseconds=20)
    timeline = FakeTimeline(play_region=(start, end))
    timeline.navigate_start()
    assert timeline._timeline_frame.playhead == start
    timeline.navigate_end()
    assert timeline._timeline_frame.playhead == end


def test_translate_timeline_without_bag_does_nothing():
    # The Left and Right keys work also when no bag is loaded
    frame = FakeTimelineFrame(None, None)
    frame.translate_timeline_left()
    frame.translate_timeline_right()
    assert (frame._stamp_left, frame._stamp_right) == (None, None)


def test_translate_timeline_moves_the_view():
    frame = FakeTimelineFrame(100.0, 200.0)
    frame.translate_timeline_left()
    assert (frame._stamp_left, frame._stamp_right) == (95.0, 195.0)
    frame.translate_timeline_right()
    assert (frame._stamp_left, frame._stamp_right) == (100.0, 200.0)
