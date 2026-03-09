from enum import Enum

class TaskStatus(Enum):
    PENDING = 0
    READY = 1
    RUNNING = 2
    SUCCESS = 3
    FAILED = 4
    CANCELED = 5
