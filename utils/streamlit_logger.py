import collections
import logging

# Bounded ring shared with the Streamlit page. deque.append and "\n".join(deque) are each a single
# C-level operation under the GIL, so concurrent producer/reader needs no lock.
LOG_BUFFER = collections.deque(maxlen=1000)


class BufferHandler(logging.Handler):
    def emit(self, record):
        try:
            LOG_BUFFER.append(self.format(record))
        except Exception:
            pass
