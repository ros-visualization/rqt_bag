# Copyright 2026 Open Robotics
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

from array import array
import gc
import os
import threading
import time
from types import SimpleNamespace

import pytest
from rclpy.serialization import serialize_message
from rclpy.time import Time

import rosbag2_py

from rqt_bag import bag_helper
from rqt_bag.bag_timeline import BagTimeline
from rqt_bag.bag_widget import BagWidget
from rqt_bag.rosbag2 import Entry, Rosbag2

from std_msgs.msg import String

TOPIC = '/chatter'
DATATYPE = 'std_msgs/msg/String'
BASE_TIME_NS = 1_700_000_000_000_000_000  # 2023-11-14T22:13:20Z
START_STAMP = Time(nanoseconds=BASE_TIME_NS)
END_STAMP = Time(nanoseconds=BASE_TIME_NS + 1)


class FakeBag:
    """
    A minimal bag for driving BagTimeline without a bag on disk.

    :param stamps_per_topic: timestamps of the messages of the bag, in nanoseconds,
        which is what a bag with a message index answers with. Without it the bag
        has no index and its timestamps can only be read from its entries.
    :param entries: the entries of a bag without a message index.
    """

    def __init__(self, topics_by_type, bag_path, stamps_per_topic=None, entries=()):
        self._topics_by_type = topics_by_type
        self.bag_path = bag_path
        self._stamps_per_topic = stamps_per_topic
        self._entries = list(entries)

    def get_topics(self):
        return [topic for topics in self._topics_by_type.values() for topic in topics]

    def size(self):
        return 16

    def get_topic_type(self, topic):
        for datatype, topics in self._topics_by_type.items():
            if topic in topics:
                return datatype
        return None

    def get_topics_by_type(self):
        return {datatype: list(topics) for datatype, topics in self._topics_by_type.items()}

    def get_earliest_timestamp(self):
        return Time(nanoseconds=BASE_TIME_NS)

    def get_latest_timestamp(self):
        return Time(nanoseconds=BASE_TIME_NS + 1)

    def estimate_num_entries_in_range(self, t_start, t_end, topic=None):
        if self._stamps_per_topic is not None:
            return sum(len(stamps) for stamps in self._stamps_per_topic.values())
        return len(self._entries)

    def entries_timestamps_in_range(self, start_stamp, end_stamp, topics=None):
        if self._stamps_per_topic is None:
            return None
        return {topic: array('q', stamps) for topic, stamps in self._stamps_per_topic.items()}

    def entries_in_range_generator(self, start_stamp, end_stamp, topics):
        # The index cache thread indexes this bag right after add_bag.
        return iter(self._entries)

    def get_entry(self, timestamp, topic=None):
        return None


def make_context():
    return SimpleNamespace(
        node=None, serial_number=lambda: 1, remove_widget=lambda widget: None)


@pytest.fixture(scope='module')
def qapp():
    os.environ.setdefault('QT_QPA_PLATFORM', 'offscreen')
    from python_qt_binding.QtWidgets import QApplication
    app = QApplication.instance()
    if app is None:
        app = QApplication([])
    return app


@pytest.fixture
def fake_bag(tmp_path):
    bag_path = tmp_path / 'fake.bag'
    bag_path.write_bytes(b'x' * 16)
    return FakeBag({DATATYPE: [TOPIC]}, str(bag_path))


@pytest.fixture
def timeline(qapp):
    timeline = BagTimeline(make_context(), False)
    yield timeline
    timeline.handle_close()


@pytest.fixture
def bag_widget(qapp):
    widget = BagWidget(make_context(), False)
    yield widget
    widget.shutdown_all()


def wait_until(condition, timeout=10.0, message='condition not met in time'):
    deadline = time.perf_counter() + timeout
    while not condition():
        assert time.perf_counter() < deadline, message
        time.sleep(0.01)


def test_get_datatype_does_not_block_while_indexing(timeline, fake_bag):
    """Painting the timeline must not wait for the indexing to release the bag lock."""
    timeline.add_bag(fake_bag)
    assert timeline.get_datatype(TOPIC) == DATATYPE

    # The index cache thread holds _bag_lock for the whole indexing of a bag;
    # simulate that with a thread that keeps the lock until released.
    lock_held = threading.Event()
    release_lock = threading.Event()

    def hold_lock():
        with timeline._bag_lock:
            lock_held.set()
            release_lock.wait(10.0)

    holder = threading.Thread(target=hold_lock)
    holder.start()
    try:
        assert lock_held.wait(5.0)
        start = time.perf_counter()
        assert timeline.get_datatype(TOPIC) == DATATYPE
        assert time.perf_counter() - start < 0.5
    finally:
        release_lock.set()
        holder.join()


def test_get_datatype_of_unknown_topic_is_none(timeline, fake_bag):
    timeline.add_bag(fake_bag)
    assert timeline.get_datatype('/does_not_exist') is None


def test_adding_bag_with_conflicting_datatype_raises(timeline, fake_bag, tmp_path):
    timeline.add_bag(fake_bag)

    other_path = tmp_path / 'other.bag'
    other_path.write_bytes(b'x' * 16)
    other_bag = FakeBag({'builtin_interfaces/msg/Int32': [TOPIC]}, str(other_path))
    with pytest.raises(Exception, match='multiple datatypes'):
        timeline.add_bag(other_bag)


def test_status_bar_shows_indexing_progress_before_playhead_is_set(bag_widget):
    # No bag is loaded, so there is no playhead yet.
    assert bag_widget._timeline._timeline_frame.playhead is None

    bag_widget._timeline.background_progress = 42
    bag_widget._update_status_bar()
    assert bag_widget.progress_bar.value() == 42
    assert bag_widget.progress_bar.isTextVisible()
    assert bag_widget.progress_bar.format() == 'Indexing %p%'

    # ... and the progress is hidden again once the indexing is done.
    bag_widget._timeline.background_progress = 0
    bag_widget._update_status_bar()
    assert not bag_widget.progress_bar.isTextVisible()


def test_status_text_overrides_indexing_progress(bag_widget):
    bag_widget._set_status_text("Loading '/some/bag' ...")
    bag_widget._timeline.background_progress = 50
    bag_widget._update_status_bar()
    assert bag_widget.progress_bar.format() == "Loading '/some/bag' ..."
    assert bag_widget.progress_bar.value() == 50
    bag_widget._set_status_text('')


def add_fake_bag(timeline, tmp_path, name, topics, **kwargs):
    """Add a bag of its own (empty) file to the timeline."""
    bag_path = tmp_path / name
    bag_path.write_bytes(b'x' * 16)
    bag = FakeBag({DATATYPE: topics}, str(bag_path), **kwargs)
    timeline.add_bag(bag)
    return bag


def test_the_index_cache_progress_is_reported_as_it_goes(timeline, tmp_path):
    # The status bar that tells that the timeline is being filled needs more than
    # one report to be able to show anything: a bag with a message index answers
    # with all of its timestamps at once, so it is their conversion into seconds
    # that the user waits for, and that has to be reported.
    stamps_per_topic = {'/a': list(range(1, 21)), '/b': list(range(1, 31))}
    add_fake_bag(timeline, tmp_path, 'indexed.bag', ['/a', '/b'],
                 stamps_per_topic=stamps_per_topic)

    reported = []
    converted = timeline.get_entries_timestamps(['/a', '/b'], START_STAMP, END_STAMP,
                                                reported.append)

    assert {topic: len(stamps) for topic, stamps in converted.items()} == {'/a': 20, '/b': 30}
    assert reported == sorted(reported), 'the progress went backwards'
    assert reported[0] < 100, 'the progress bar has nothing to show until the very end'
    assert reported[-1] == 100
    # one report per topic, so that the bar advances instead of jumping to the end
    assert len(set(reported)) == len(stamps_per_topic)

    # and the same query without a callback answers the same
    assert timeline.get_entries_timestamps(['/a', '/b'], START_STAMP, END_STAMP) == converted


def test_the_index_cache_progress_is_reported_within_one_topic(timeline, tmp_path, monkeypatch):
    """A bag of one busy topic reports its progress too, not only once it is done."""
    monkeypatch.setattr('rqt_bag.bag_timeline.STAMPS_CONVERT_BATCH_SIZE', 25)
    add_fake_bag(timeline, tmp_path, 'busy.bag', ['/a'],
                 stamps_per_topic={'/a': list(range(1, 201))})

    reported = []
    converted = timeline.get_entries_timestamps(['/a'], START_STAMP, END_STAMP, reported.append)

    assert converted['/a'] == [bag_helper.to_sec(Time(nanoseconds=stamp))
                               for stamp in range(1, 201)], 'stamps were lost or reordered'
    assert reported == [12, 25, 37, 50, 62, 75, 87, 100]


def test_the_progress_of_a_bag_without_index_is_reported_too(timeline, tmp_path):
    """Bags read through their storage plugin report like before indexes existed."""
    add_fake_bag(timeline, tmp_path, 'plain.bag', ['/a'],
                 entries=[Entry('/a', b'', BASE_TIME_NS + i) for i in range(50)])

    reported = []
    converted = timeline.get_entries_timestamps(['/a'], START_STAMP, END_STAMP, reported.append)

    assert len(converted['/a']) == 50
    assert reported == list(range(2, 101, 2))


@pytest.fixture
def tiny_bag(tmp_path):
    bag_dir = str(tmp_path / 'tiny_bag')
    writer = rosbag2_py.SequentialWriter()
    writer.open(rosbag2_py.StorageOptions(uri=bag_dir, storage_id='mcap'),
                rosbag2_py.ConverterOptions())
    writer.create_topic(rosbag2_py.TopicMetadata(
        id=0, name=TOPIC, type=DATATYPE, serialization_format='cdr'))
    msg = String()
    msg.data = 'hello'
    writer.write(TOPIC, serialize_message(msg), BASE_TIME_NS)
    del writer
    gc.collect()
    return bag_dir


def test_load_bag_opens_the_bag_in_background(bag_widget, tiny_bag, qapp):
    # load_bag only enqueues the filename, so the GUI thread stays responsive
    # even while large bags are being opened.
    start = time.perf_counter()
    bag_widget.load_bag(tiny_bag)
    assert time.perf_counter() - start < 0.5

    def bag_loaded():
        qapp.processEvents()  # deliver the queued bag_opened signal
        return bool(bag_widget._timeline._bags)

    wait_until(bag_loaded, message='the bag was not loaded in the background')

    assert len(bag_widget._timeline._bags) == 1
    assert bag_widget._timeline.get_datatype(TOPIC) == DATATYPE
    assert bag_widget._timeline._timeline_frame.playhead is not None
    assert bag_widget._status_text == ''


def test_load_bag_failure_keeps_the_ui_usable(bag_widget, qapp):
    bag_widget.load_bag('/does/not/exist')

    def failed():
        qapp.processEvents()
        return 'failed' in bag_widget._status_text

    wait_until(failed, message='the load failure was not reported')

    assert bag_widget._timeline._bags == []
    assert 'failed' in bag_widget._status_text


@pytest.mark.parametrize('full_timeline', [False, True])
def test_save_selected_topics_and_region(bag_widget, tmp_path, monkeypatch, full_timeline):
    """Export just the selected messages, including both ends of the time range."""
    from python_qt_binding.QtWidgets import QFileDialog

    source = str(tmp_path / 'source')
    target = str(tmp_path / 'selection')
    writer = rosbag2_py.SequentialWriter()
    writer.open(rosbag2_py.StorageOptions(uri=source, storage_id='mcap'),
                rosbag2_py.ConverterOptions())
    for topic in (TOPIC, '/other'):
        writer.create_topic(rosbag2_py.TopicMetadata(
            id=0, name=topic, type=DATATYPE, serialization_format='cdr'))
    second = 1_000_000_000
    stamps = [BASE_TIME_NS + i * second for i in range(5)]
    # A float round trip moves the first stamp forward and the last one back.
    stamps[0] += 123
    stamps[-1] += 111
    for i, topic in enumerate([TOPIC, TOPIC, '/other', TOPIC, TOPIC]):
        writer.write(topic, serialize_message(String(data=str(i))), stamps[i])
    writer.close()

    bag_widget._bag_opened(Rosbag2(source), source, None)
    assert bag_widget.save_button.isEnabled()
    timeline = bag_widget._timeline
    frame = timeline._timeline_frame
    if full_timeline:
        frame._selected_left = bag_helper.to_sec(frame.start_stamp)
        frame._selected_right = bag_helper.to_sec(frame.end_stamp)
        expected = (0, 1, 3, 4)
    else:
        frame._selected_left = stamps[1] / second
        frame._selected_right = stamps[3] / second
        expected = (1, 3)
    monkeypatch.setattr(QFileDialog, 'getSaveFileName', lambda *args: (target, ''))
    bag_widget.save_button.click()
    selection = bag_widget.topic_selection
    assert not selection.from_nodes_button.isVisible()
    assert not selection.ok_button.isEnabled()
    selection.items_list[selection.topic_list.index(TOPIC)].click()
    selection.ok_button.click()
    timeline._export_thread.join(10)
    assert not timeline._export_thread.is_alive()
    assert timeline.background_task is None

    result = Rosbag2(target)
    assert result.get_topics() == [TOPIC]
    entries = result.get_entries_in_range(
        result.get_earliest_timestamp(), result.get_latest_timestamp())
    assert [(e.timestamp, e.data) for e in entries] == [
        (stamps[i], serialize_message(String(data=str(i)))) for i in expected]


def test_cancel_export(bag_widget, tiny_bag, monkeypatch):
    """Canceling the save dialog must not start an export."""
    from python_qt_binding.QtWidgets import QFileDialog

    bag_widget._bag_opened(Rosbag2(tiny_bag), tiny_bag, None)
    monkeypatch.setattr(QFileDialog, 'getSaveFileName', lambda *args: ('', ''))
    monkeypatch.setattr(bag_widget._timeline, 'copy_region_to_bag',
                        lambda *args: pytest.fail('Unexpected export'))
    bag_widget.save_button.click()
    selection = bag_widget.topic_selection
    selection.item_all.click()
    selection.ok_button.click()
    assert bag_widget.save_button.isEnabled()


def test_save_disabled_for_bag_without_messages(bag_widget, tmp_path):
    """A topic in the metadata alone does not give us a time range to export."""
    source = str(tmp_path / 'empty')
    writer = rosbag2_py.SequentialWriter()
    writer.open(rosbag2_py.StorageOptions(uri=source, storage_id='mcap'),
                rosbag2_py.ConverterOptions())
    writer.create_topic(rosbag2_py.TopicMetadata(
        id=0, name=TOPIC, type=DATATYPE, serialization_format='cdr'))
    writer.close()

    bag_widget._bag_opened(Rosbag2(source), source, None)
    assert not bag_widget.save_button.isEnabled()


def test_export_does_not_block_navigation(timeline, tiny_bag, tmp_path, monkeypatch):
    """A slow or failing writer must not monopolize the timeline reader."""
    writing = threading.Event()
    resume = threading.Event()

    class SlowWriter(rosbag2_py.SequentialWriter):

        def write(self, *args):
            writing.set()
            resume.wait(10)
            raise OSError('write failed')

    bag = Rosbag2(tiny_bag, index_plugin_classes=[])
    timeline.add_bag(bag)
    monkeypatch.setattr(rosbag2_py, 'SequentialWriter', SlowWriter)
    timeline.copy_region_to_bag(str(tmp_path / 'selection'), [TOPIC])
    try:
        assert writing.wait(10)
        assert timeline._bag_lock.acquire(timeout=1)
        try:
            assert timeline.get_entry_timestamp_after(
                Time(nanoseconds=BASE_TIME_NS - 1), TOPIC) == (bag, START_STAMP)
        finally:
            timeline._bag_lock.release()
    finally:
        resume.set()
        timeline._export_thread.join(10)
    assert not timeline._export_thread.is_alive()
    assert timeline.background_task is None
    assert bag.get_entry(START_STAMP, TOPIC).timestamp == BASE_TIME_NS
