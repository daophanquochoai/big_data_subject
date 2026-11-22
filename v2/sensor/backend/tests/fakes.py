"""Sink giả cùng giao diện với KafkaSink, giữ Bản tin trong bộ nhớ."""


class MemorySink:
    def __init__(self, capacity=None):
        self.messages = []  # (topic, key, value)
        self.capacity = capacity
        self.acked = self.errors = 0
        self.ok = True

    def send(self, topic, key, value):
        if self.capacity is not None and len(self.messages) >= self.capacity:
            return False
        self.messages.append((topic, key, value))
        self.acked += 1
        return True

    def poll(self):
        pass

    def queue_len(self):
        return 0
