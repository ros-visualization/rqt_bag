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

import math
import os
import queue
import threading
import time
from typing import Callable

from ament_index_python import get_resource

from python_qt_binding import loadUi
from python_qt_binding.QtCore import qDebug, QObject, QSettings, Qt, QTimer, qWarning, Signal
from python_qt_binding.QtGui import QIcon
from python_qt_binding.QtWidgets import QFileDialog, QGraphicsView, QWidget
from qt_gui.settings import Settings
from qt_gui.settings_proxy import SettingsProxy

from rclpy import logging

from rqt_bag import bag_helper

from .bag_timeline import BagTimeline
from .rosbag2 import Rosbag2
from .topic_selection import TopicSelection


class BagGraphicsView(QGraphicsView):

    resized = Signal()

    def __init__(self, parent=None):
        super().__init__()

    def resizeEvent(self, event):
        # QAbstractScrollArea::resizeEvent() is what recomputes the scroll bar
        # ranges from the new viewport size, so it has to run before the scene
        # rect is adjusted in reaction to the signal below. Swallowing the event
        # instead leaves the ranges at the values of the previous (larger)
        # viewport, which makes the bottom of the timeline unreachable.
        super(BagGraphicsView, self).resizeEvent(event)
        self.resized.emit()


class BagLoader(QObject):
    """
    Opens bag files in the background.

    Reading the metadata of a bag can take a long time for large bags, so bags
    are opened outside of the GUI thread; the opened bag (or the error) is
    delivered to the GUI thread via the bag_opened signal.
    """

    bag_opened = Signal(object, object, object)  # (bag or None, filename, error or None)

    def __init__(self):
        super(BagLoader, self).__init__()
        self._filenames = queue.Queue()

        qsettings = QSettings(
            QSettings.Format.IniFormat, QSettings.Scope.UserScope, 'ros.org', 'rqt_gui')
        settings = Settings(SettingsProxy(qsettings), 'plugin_manager')
        # cache of the discovery of the bag index plugins, see Rosbag2.__init__
        self._index_plugin_cache_settings = (
            settings.get_settings('discovery_data').get_settings('rqt_bag_index'))

        # Opening a bag cannot be interrupted. A daemon thread can be left behind
        # when the widget is closed in the middle of it.
        self._thread = threading.Thread(target=self._run, daemon=True)

    def start(self):
        self._thread.start()

    def load(self, filename, index_progress_cb: Callable[[int], None] | None = None):
        self._filenames.put((filename, index_progress_cb))

    def stop(self):
        self._filenames.put((None, None))
        self._thread.join(2.0)

    def _run(self):
        while True:
            filename, progress_cb = self._filenames.get()
            if filename is None:
                return
            bag, error = None, None
            try:
                bag = Rosbag2(
                    filename,
                    index_plugin_cache_settings=self._index_plugin_cache_settings,
                    index_progress_cb=progress_cb)
            except Exception as ex:
                error = str(ex)
            try:
                self.bag_opened.emit(bag, filename, error)
            except RuntimeError:
                # The widget was closed while the bag was being opened.
                return


class BagWidget(QWidget):
    """
    Widget for use with Bag class to display and replay bag files.

    Handles all widget callbacks and contains the instance of BagTimeline for storing visualizing
    bag data
    """

    last_open_dir = os.getcwd()
    set_status_text = Signal(str)

    def __init__(self, context, publish_clock):
        """
        Construct a BagWidget object.

        :param context: plugin context hook to enable adding widgets as a ROS_GUI pane,
            ''PluginContext''
        """
        super().__init__()
        self._node = context.node
        self._logger = logging.get_logger('rqt_bag.BagWidget')
        _, package_path = get_resource('packages', 'rqt_bag')
        ui_file = os.path.join(package_path, 'share', 'rqt_bag', 'resource', 'bag_widget.ui')
        loadUi(ui_file, self, {'BagGraphicsView': BagGraphicsView})

        self.setObjectName('BagWidget')

        self._timeline = BagTimeline(context, publish_clock)
        self.graphics_view.setScene(self._timeline)

        self.graphics_view.resized.connect(self._update_scene_rect)
        self.graphics_view.setMouseTracking(True)

        self.play_icon = QIcon.fromTheme('media-playback-start')
        self.pause_icon = QIcon.fromTheme('media-playback-pause')
        self.play_button.setIcon(self.play_icon)
        self.begin_button.setIcon(QIcon.fromTheme('media-skip-backward'))
        self.end_button.setIcon(QIcon.fromTheme('media-skip-forward'))
        self.slower_button.setIcon(QIcon.fromTheme('media-seek-backward'))
        self.faster_button.setIcon(QIcon.fromTheme('media-seek-forward'))
        self.previous_button.setIcon(QIcon.fromTheme('go-previous'))
        self.next_button.setIcon(QIcon.fromTheme('go-next'))
        self.zoom_in_button.setIcon(QIcon.fromTheme('add'))
        self.zoom_out_button.setIcon(QIcon.fromTheme('remove'))
        self.zoom_all_button.setIcon(QIcon.fromTheme('search'))
        self.thumbs_button.setIcon(QIcon.fromTheme('image'))
        self.record_button.setIcon(QIcon.fromTheme('media-record'))
        self.load_button.setIcon(QIcon.fromTheme('document-open'))
        self.save_button.setIcon(QIcon.fromTheme('document-save'))

        self.play_button.clicked[bool].connect(self._handle_play_clicked)
        self.thumbs_button.clicked[bool].connect(self._handle_thumbs_clicked)
        self.zoom_in_button.clicked[bool].connect(self._handle_zoom_in_clicked)
        self.zoom_out_button.clicked[bool].connect(self._handle_zoom_out_clicked)
        self.zoom_all_button.clicked[bool].connect(self._handle_zoom_all_clicked)
        self.previous_button.clicked[bool].connect(self._handle_previous_clicked)
        self.next_button.clicked[bool].connect(self._handle_next_clicked)
        self.faster_button.clicked[bool].connect(self._handle_faster_clicked)
        self.slower_button.clicked[bool].connect(self._handle_slower_clicked)
        self.begin_button.clicked[bool].connect(self._handle_begin_clicked)
        self.end_button.clicked[bool].connect(self._handle_end_clicked)
        self.record_button.clicked[bool].connect(self._handle_record_clicked)
        self.load_button.clicked[bool].connect(self._handle_load_clicked)
        self.save_button.clicked[bool].connect(self._handle_save_clicked)
        self.graphics_view.wheelEvent = self.on_mousewheel
        self.closeEvent = self.handle_close
        self.keyPressEvent = self.on_key_press
        # TODO when the closeEvent is properly called by ROS_GUI implement that
        # event instead of destroyed
        self.destroyed.connect(self.handle_destroy)

        self.graphics_view.keyPressEvent = self.graphics_view_on_key_press
        self.play_button.setEnabled(False)
        self.thumbs_button.setEnabled(False)
        self.zoom_in_button.setEnabled(False)
        self.zoom_out_button.setEnabled(False)
        self.zoom_all_button.setEnabled(False)
        self.previous_button.setEnabled(False)
        self.next_button.setEnabled(False)
        self.faster_button.setEnabled(False)
        self.slower_button.setEnabled(False)
        self.begin_button.setEnabled(False)
        self.end_button.setEnabled(False)
        self.save_button.setEnabled(False)

        self._recording = False
        self._status_text = ''
        self._closing = False
        self._entry_loading_refresh_pending = False

        self._timeline.status_bar_changed_signal.connect(self._update_status_bar)
        self._timeline.export_status_changed.connect(self.set_status_text.emit)
        # the timeline only calculates its own bounds while it is drawn, so it has to report
        # them back. the update is queued to leave the current paint event alone
        self._timeline.timeline_height_changed.connect(
            self._update_scene_rect, Qt.ConnectionType.QueuedConnection)
        self.set_status_text.connect(self._set_status_text)

        # Bags are opened in the background so that the GUI stays responsive
        # while large bags are being loaded.
        self._bag_loader = BagLoader()
        self._bag_loader.bag_opened.connect(self._bag_opened)
        self._bag_loader.start()

    def graphics_view_on_key_press(self, event):
        key = event.key()
        if key in (
                Qt.Key.Key_Left, Qt.Key.Key_Right, Qt.Key.Key_Up, Qt.Key.Key_Down,
                Qt.Key.Key_PageUp, Qt.Key.Key_PageDown):
            # This causes the graphics view to ignore these keys so they can be caught
            # by the bag_widget keyPressEvent
            event.ignore()
        else:
            # Maintains functionality for all other keys QGraphicsView implements
            QGraphicsView.keyPressEvent(self.graphics_view, event)

    # callbacks for ui events
    def on_key_press(self, event):
        key = event.key()
        if key == Qt.Key.Key_Space:
            self._timeline.toggle_play()
        elif key == Qt.Key.Key_Home:
            self._timeline.navigate_start()
        elif key == Qt.Key.Key_End:
            self._handle_end_clicked()
        elif key == Qt.Key.Key_Plus or key == Qt.Key.Key_Equal:
            self._handle_faster_clicked()
        elif key == Qt.Key.Key_Minus:
            self._handle_slower_clicked()
        elif key == Qt.Key.Key_Left:
            self._timeline.translate_timeline_left()
        elif key == Qt.Key.Key_Right:
            self._timeline.translate_timeline_right()
        elif key == Qt.Key.Key_Up or key == Qt.Key.Key_PageUp:
            self._handle_zoom_in_clicked()
        elif key == Qt.Key.Key_Down or key == Qt.Key.Key_PageDown:
            self._handle_zoom_out_clicked()

    def handle_destroy(self, args):
        self._timeline.handle_close()

    def handle_close(self, event):
        self.shutdown_all()

        event.accept()

    def _update_scene_rect(self):
        # TODO The -2 allows a buffer zone to make sure the scroll bars do not
        # appear when not needed. # On some systems (Lucid) this doesn't function
        # properly # need to look at a method to determine the maximum size of the
        # scene that # will maintain a proper no scrollbar fit in the view.
        self.graphics_view.scene().setSceneRect(
            0, 0, self.graphics_view.width() - 2,
            max(self.graphics_view.height() - 2, self._timeline._timeline_frame.scene_height))

    def _handle_publish_clicked(self, checked):
        self._timeline.set_publishing_state(checked)

    def _handle_play_clicked(self, checked):
        if checked:
            self.play_button.setIcon(self.pause_icon)
            self._timeline.navigate_play()
        else:
            self.play_button.setIcon(self.play_icon)
            self._timeline.navigate_stop()

    def _handle_next_clicked(self):
        self._timeline.navigate_next()
        self.play_button.setChecked(False)
        self.play_button.setIcon(self.play_icon)

    def _handle_previous_clicked(self):
        self._timeline.navigate_previous()
        self.play_button.setChecked(False)
        self.play_button.setIcon(self.play_icon)

    def _handle_faster_clicked(self):
        self._timeline.navigate_fastforward()
        self.play_button.setChecked(True)
        self.play_button.setIcon(self.pause_icon)

    def _handle_slower_clicked(self):
        self._timeline.navigate_rewind()
        self.play_button.setChecked(True)
        self.play_button.setIcon(self.pause_icon)

    def _handle_begin_clicked(self):
        self._timeline.navigate_start()

    def _handle_end_clicked(self):
        self._timeline.navigate_end()

    def _handle_thumbs_clicked(self, checked):
        self._timeline._timeline_frame.set_renderers_active(checked)

    def _handle_zoom_all_clicked(self):
        self._timeline.reset_zoom()

    def _handle_zoom_out_clicked(self):
        self._timeline.zoom_out()

    def _handle_zoom_in_clicked(self):
        self._timeline.zoom_in()

    def _handle_record_clicked(self):
        if self._recording:
            self._timeline.toggle_recording()
            return

        # TODO Implement limiting by regex and by number of messages per topic
        self.topic_selection = TopicSelection(self._timeline._context.node)
        self.topic_selection.recordSettingsSelected.connect(self._on_record_settings_selected)

    def _on_record_settings_selected(self, all_topics, selected_topics):
        # Get bag name to record to, prepopulating the dialog input with the current time
        proposed_filename = time.strftime('%Y-%m-%d-%H-%M-%S', time.localtime(time.time()))
        filename = QFileDialog.getSaveFileName(self,
                                               self.tr('Select name for new rosbag'),
                                               proposed_filename)

        if filename[0] != '':
            record_filename = filename[0].strip()
            if record_filename.endswith('.bag'):
                record_filename = record_filename[:-len('.bag')]

            self._logger.info('Recording to %s.' % record_filename)

            self.load_button.setEnabled(False)
            self.save_button.setEnabled(True)
            self._recording = True
            self._timeline.record_bag(record_filename, all_topics, selected_topics)

    def _handle_load_clicked(self):
        # Create a dialog explicitly so that we can set options on it. We're currently using
        # a native dialog which is not able to multi-select directories
        dialog = QFileDialog(self)
        dialog.setFileMode(QFileDialog.FileMode.Directory)
        dialog.setOption(QFileDialog.Option.ShowDirsOnly, True)

        if not dialog.exec():
            return
        filenames = dialog.selectedFiles()
        if filenames:
            self.last_open_dir = filenames[0]
        for filename in filenames:
            self.load_bag(filename)

    def load_bag(self, filename):
        """
        Load a bag file.

        The bag is opened in the background; the timeline is updated from
        _bag_opened() once the bag has been read.
        """
        qDebug(f"Loading '{filename.encode(errors='replace')}' ...")

        # QProgressBar can EITHER: show text or show a bouncing loading bar,
        #  but apparently the text is hidden when the bounding loading bar is
        #  shown
        # self.progress_bar.setRange(0, 0)
        self.set_status_text.emit(f"Loading '{os.path.split(filename)[0]}' ...")

        def index_progress_cb(progress: int):
            self.set_status_text.emit(
                f"Building bag index '{os.path.split(filename)[0]}': {progress}%")

        self._bag_loader.load(filename, index_progress_cb)

    def _bag_opened(self, bag, filename, error):
        """Add a bag opened by the loader thread to the timeline."""
        if self._closing:
            return
        if bag is None:
            qWarning(f"Loading '{filename.encode(errors='replace')}' failed due to: {error}")
            self.set_status_text.emit("Loading '%s' failed due to: %s" % (filename, error))
            return

        qDebug(f'Loading bag from metadata file "{filename}" Succeeded')

        self.play_button.setEnabled(True)
        self.thumbs_button.setEnabled(True)
        self.zoom_in_button.setEnabled(True)
        self.zoom_out_button.setEnabled(True)
        self.zoom_all_button.setEnabled(True)
        self.next_button.setEnabled(True)
        self.previous_button.setEnabled(True)
        self.faster_button.setEnabled(True)
        self.slower_button.setEnabled(True)
        self.begin_button.setEnabled(True)
        self.end_button.setEnabled(True)
        self.record_button.setEnabled(False)
        self._timeline.add_bag(bag)
        self.save_button.setEnabled(self._timeline._get_start_stamp() is not None)
        qDebug(f"Done loading '{filename.encode(errors='replace')}'")
        # put the progress bar back the way it was
        self.set_status_text.emit('')
        # reset zoom to show entirety of all loaded bags
        self._timeline.reset_zoom()
        # After loading bag(s), force a resize event on the bag widget so that
        # it can take the new height of the timeline into account (and show
        # the scroll bar if necessary)
        self.update_size()

        # self.progress_bar.setFormat(progress_format)
        # self.progress_bar.setTextVisible(progress_text_visible) # causes a segfault :(
        # self.progress_bar.setRange(0, 100)
        # self clear loading filename

    def _handle_save_clicked(self):
        # If we are currently recording, close the bag.
        if self._recording:
            self._timeline.stop_recorder()
            self._recording = False
            self.save_button.setEnabled(False)
            self.load_button.setEnabled(True)
            return
        topics = self._timeline._get_topics()
        if not topics:
            return
        previous_selection = getattr(self, 'topic_selection', None)
        if previous_selection:
            previous_selection.close()
        self.topic_selection = TopicSelection(self._timeline._context.node, export_topics=topics)
        self.topic_selection.export_topics_selected.connect(self._on_export_topics_selected)

    def _on_export_topics_selected(self, topics):
        # Get the bag name to save to, prepopulating the dialog input with the current time
        proposed_filename = time.strftime('%Y-%m-%d-%H-%M-%S', time.localtime(time.time()))
        filename = QFileDialog.getSaveFileName(self,
                                               self.tr('Save selected region...'),
                                               proposed_filename)
        if filename[0] != '':
            self._timeline.copy_region_to_bag(filename[0], topics)

    def _set_status_text(self, text):
        self._status_text = text
        if text:
            self.progress_bar.setFormat(text)
            self.progress_bar.setTextVisible(True)
        else:
            self.progress_bar.setTextVisible(False)

    def _filesize_to_str(self, size):
        size_name = ('B', 'KB', 'MB', 'GB', 'TB', 'PB', 'EB', 'ZB', 'YB')
        i = int(math.floor(math.log(size, 1024)))
        p = math.pow(1024, i)
        s = round(size / p, 2)
        if s > 0:
            return '%s %s' % (s, size_name[i])
        return '0 B'

    def _stamp_to_str(self, t):
        """
        Convert a rclpy.time.Time to a human-readable string.

        @param t: time to convert
        @type  t: rclpy.time.Time
        """
        t_sec, t_nsec = t.seconds_nanoseconds()
        if t_sec < (60 * 60 * 24 * 365 * 5):
            # Display timestamps earlier than 1975 as seconds
            return '%.3fs' % t_sec
        else:
            return time.strftime('%b %d %Y %H:%M:%S',
                                 time.localtime(t_sec)) + '.%03d' % (t_nsec * 1e-9)

    def _refresh_entry_loading_status(self):
        self._entry_loading_refresh_pending = False
        self._update_status_bar()

    def _update_status_bar(self):
        # TODO Figure out why this function is causing a "RuntimeError: wrapped
        # C/C++ object of %S has been deleted" on close if the playhead is moving
        try:
            # Background Process Status
            background_progress = self._timeline.background_progress
            with self._timeline.entry_load_lock:
                entry_loads_in_progress = self._timeline.entry_loads_in_progress
                entry_loading_started_time = self._timeline.entry_loading_started_time
            # debounce to avoid flickering in the statusbar for very short loads
            can_show_entry_loading = (
                entry_loading_started_time is not None and
                time.time() - entry_loading_started_time > 0.25)
            if entry_loads_in_progress > 0 and not can_show_entry_loading and \
                    not self._entry_loading_refresh_pending:
                # nothing else may update the status bar once the debounce time is over
                self._entry_loading_refresh_pending = True
                QTimer.singleShot(300, self._refresh_entry_loading_status)
            if self._status_text == '':
                if background_progress > 0:
                    self.progress_bar.setFormat('Indexing %p%')
                    self.progress_bar.setTextVisible(True)
                elif entry_loads_in_progress > 0 and can_show_entry_loading:
                    self.progress_bar.setFormat(
                        f'Messages to be loaded: {entry_loads_in_progress}')
                    self.progress_bar.setTextVisible(True)
                else:
                    self.progress_bar.setTextVisible(False)
            self.progress_bar.setValue(background_progress)

            if self._timeline._timeline_frame.playhead is None or \
                    self._timeline._timeline_frame.start_stamp is None:
                return

            # Raw timestamp
            playhead_sec = bag_helper.to_sec(self._timeline._timeline_frame.playhead)
            self.stamp_label.setText('%.9fs' % playhead_sec)

            # Human-readable time
            self.date_label.setText(
                self._stamp_to_str(self._timeline._timeline_frame.playhead))

            # Elapsed time (in seconds)
            self.seconds_label.setText(
                '%.3fs' % bag_helper.to_sec(self._timeline._timeline_frame.playhead -
                                            self._timeline._timeline_frame.start_stamp))

            # File size
            self.filesize_label.setText(self._filesize_to_str(self._timeline.file_size()))

            # Play speed
            spd = self._timeline.play_speed
            if spd != 0.0:
                if spd > 1.0:
                    spd_str = '>> %.0fx' % spd
                elif spd == 1.0:
                    spd_str = '>'
                elif spd > 0.0:
                    spd_str = '> 1/%.0fx' % (1.0 / spd)
                elif spd > -1.0:
                    spd_str = '< 1/%.0fx' % (1.0 / -spd)
                elif spd == -1.0:
                    spd_str = '<'
                else:
                    spd_str = '<< %.0fx' % -spd
                self.playspeed_label.setText(spd_str)
            else:
                self.playspeed_label.setText('')
        except Exception:
            return
    # Shutdown all members

    def shutdown_all(self):
        self._closing = True
        selection = getattr(self, 'topic_selection', None)
        if selection:
            selection.close()
        self._bag_loader.stop()
        self._timeline.handle_close()

    def update_size(self):
        self._update_scene_rect()

    def on_mousewheel(self, event):
        # scroll -> scroll the page up and down
        # ctrl+scroll -> zoom-in or zoom out timeline
        if event.modifiers() & Qt.KeyboardModifier.ControlModifier:
            self._timeline._timeline_frame.on_mousewheel(event)
        else:
            BagGraphicsView.wheelEvent(self.graphics_view, event)
