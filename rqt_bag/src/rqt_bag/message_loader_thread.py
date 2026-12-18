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

import threading


class MessageLoaderThread(threading.Thread):
    """
    Waits for a new playhead position on the given topic, then loads the message at that position
    and notifies the view threads.

    One thread per topic.  Maintains a cache of recently loaded messages.
    """

    def __init__(self, timeline, topic):
        threading.Thread.__init__(self)

        self.timeline = timeline
        self.topic = topic

        self.bag_playhead_position = None
        self._seen_playhead_generation = timeline.playhead_generation

        self._message_cache_capacity = 50
        self._message_cache = {}
        self._message_cache_keys = []

        self._stop_flag = False

        self.setDaemon(True)
        self.start()

    def reset(self):
        self.bag_playhead_position = None

    def run(self):
        while not self._stop_flag:
            # Wait for the playhead to move
            cv = self.timeline._playhead_positions_cvs[self.topic]
            with cv:
                while self.timeline.playhead_generation == self._seen_playhead_generation:
                    cv.wait()
                    if self._stop_flag:
                        return
                self._seen_playhead_generation = self.timeline.playhead_generation

            # Don't bother looking the message up if there are no listeners. A new
            # listener resets this loader and wakes it up again.
            if not self.timeline.has_listeners(self.topic):
                continue

            # Resolve the position of the playhead on this topic.
            playhead = self.timeline._timeline_frame.playhead
            if playhead is None:
                bag, playhead_position = None, None
            else:
                bag, stamp = self.timeline.get_entry_timestamp(playhead, self.topic)
                playhead_position = stamp.nanoseconds if stamp is not None else None

            if self.bag_playhead_position == (bag, playhead_position):
                continue
            self.bag_playhead_position = (bag, playhead_position)
            with cv:
                self.timeline._playhead_positions[self.topic] = (bag, playhead_position)

            # Load the message
            if playhead_position is None:
                msg_data = None
            else:
                msg_data = self._get_message(bag, playhead_position)

            # Inform the views
            messages_cv = self.timeline._messages_cvs[self.topic]
            with messages_cv:
                self.timeline._messages[self.topic] = (bag, msg_data)
                messages_cv.notify_all()      # notify all views that a message is loaded

    def _get_message(self, bag, position):
        key = '%s%s' % (bag.bag_path, str(position))
        if key in self._message_cache:
            return self._message_cache[key]

        msg_data = self.timeline.read_message(bag, position, self.topic)

        self._message_cache[key] = msg_data
        self._message_cache_keys.append(key)

        if len(self._message_cache) > self._message_cache_capacity:
            oldest_key = self._message_cache_keys[0]
            del self._message_cache[oldest_key]
            self._message_cache_keys.remove(oldest_key)

        return msg_data

    def stop(self):
        self._stop_flag = True
        cv = self.timeline._playhead_positions_cvs[self.topic]
        with cv:
            cv.notify_all()
