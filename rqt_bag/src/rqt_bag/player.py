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

"""Player listens to messages from the timeline and publishes them to ROS."""


from python_qt_binding.QtCore import QObject
from rclpy.qos import DurabilityPolicy, HistoryPolicy, QoSProfile, ReliabilityPolicy
from rclpy.time import Time
from rosbag2_py import convert_rclcpp_qos_to_rclpy_qos
from rosgraph_msgs.msg import Clock

from rqt_bag.rosbag2 import MessageTypeUnavailableError

CLOCK_TOPIC = '/clock'


class Player(QObject):
    """Handles publishing messages as the playhead passes over their position."""

    def __init__(self, node, timeline):
        super().__init__()
        self._node = node
        self._logger = self._node.get_logger().get_child('rqt_bag.Player')
        self.timeline = timeline

        self._publishing = set()
        self._publishers = {}
        # Topics whose unavailable message type has already been reported
        self._unavailable_topics = set()

        self._publish_clock = False
        self._last_clock = 0  # nanoseconds
        self._resume = False

    def resume(self):
        self._resume = True

    def is_publishing(self, topic):
        return topic in self._publishing

    def start_publishing(self, topic):
        if topic in self._publishing:
            return
        self._publishing.add(topic)
        self.timeline.add_listener(topic, self)

    def stop_publishing(self, topic):
        if topic not in self._publishing:
            return
        self.timeline.remove_listener(topic, self)

        if topic in self._publishers:
            self._node.destroy_publisher(self._publishers[topic])
            del self._publishers[topic]

        self._publishing.remove(topic)

    def start_clock_publishing(self):
        if CLOCK_TOPIC not in self._publishers:
            # Equivalent to rclcpp::ClockQoS, which is not available from rclpy
            clock_qos = QoSProfile(
                history=HistoryPolicy.KEEP_LAST,
                depth=1,
                reliability=ReliabilityPolicy.BEST_EFFORT,
                durability=DurabilityPolicy.VOLATILE,
            )
            # Activate clock publishing only if the publisher was created successful
            self._publish_clock = self.create_publisher(CLOCK_TOPIC, Clock(), clock_qos)

    def stop_clock_publishing(self):
        self._publish_clock = False
        if CLOCK_TOPIC in self._publishers:
            self._node.destroy_publisher(self._publishers[CLOCK_TOPIC])
            del self._publishers[CLOCK_TOPIC]

    def stop(self):
        for topic in list(self._publishing):
            self.stop_publishing(topic)
        self.stop_clock_publishing()

    def create_publisher(self, topic, ros_message, offered_qos_profile):
        ros_msg_type = type(ros_message)
        try:
            # Publish based on the original recorded QoS settings
            self._publishers[topic] = self._node.create_publisher(ros_msg_type, topic,
                                                                  qos_profile=offered_qos_profile)
            return True
        except Exception as ex:
            # Any errors, stop listening/publishing to this topic
            self._logger.error(
                'Error creating publisher on topic %s for type %s. \nError text: %s' %
                (topic, str(ros_msg_type), str(ex)))
            if topic != CLOCK_TOPIC:
                self.stop_publishing(topic)
            return False

    def message_viewed(self, bag, entry):
        """
        Publish a message when it is viewed.

        :param bag: the bag the message is in, ''rqt_bag.rosbag2.Rosbag2''
        :param entry: the bag entry
        """
        # Don't publish unless the playhead is moving forward. Stepping forward while
        # paused publishes through publish_step() instead.
        if self.timeline.play_speed <= 0.0:
            return

        self._publish(bag, entry)

    def publish_step(self, previous_playhead, playhead):
        """
        Publish the messages that a step forward moved the playhead onto.

        This is what play_next does in `ros2 bag play`.

        :param previous_playhead: the playhead before the step, ''rclpy.time.Time''
        :param playhead: the playhead after the step, ''rclpy.time.Time''
        """
        if previous_playhead is None or playhead is None or playhead <= previous_playhead:
            return

        for topic in list(self._publishing):
            bag, entry = self.timeline.get_entry(playhead, topic)
            if entry is not None and entry.timestamp > previous_playhead.nanoseconds:
                self._publish(bag, entry)

    def _publish(self, bag, entry):
        try:
            (ros_message, _) = bag.deserialize_entry(entry)
        except MessageTypeUnavailableError as ex:
            # The message package is not installed in the current environment; skip
            # the message and keep playing instead of taking the GUI down. Report it
            # only once per topic, since every message of the topic fails the same way.
            if entry.topic not in self._unavailable_topics:
                self._unavailable_topics.add(entry.topic)
                self._logger.error(f'Cannot publish messages on topic {entry.topic}: {ex}')
            return

        # Create publisher if this is the first message on the topic
        if entry.topic not in self._publishers:
            offered_qos_profiles = bag.get_topic_metadata(entry.topic).offered_qos_profiles
            if offered_qos_profiles:
                qos = convert_rclcpp_qos_to_rclpy_qos(offered_qos_profiles[0])
            else:
                # The bag does not say how the topic was published (it was not recorded
                # by `ros2 bag record`, for instance), so use the default QoS.
                qos = QoSProfile(depth=10)
            self.create_publisher(entry.topic, ros_message, qos)

        if self._publish_clock:
            if self._resume or self._last_clock < entry.timestamp:
                self._resume = False
                self._last_clock = entry.timestamp
                clock_msg = Clock()
                clock_msg.clock = Time(nanoseconds=entry.timestamp).to_msg()
                self._publishers[CLOCK_TOPIC].publish(clock_msg)

        self._publishers[entry.topic].publish(ros_message)

    def message_cleared(self):
        pass

    def event(self, event):
        """
        Process events posted by post_event.

        It will call message_cleared or message_viewed with the relevant data.
        """
        bag, entry = event.data
        if entry:
            self.message_viewed(bag, entry)
        else:
            self.message_cleared()
        return True
