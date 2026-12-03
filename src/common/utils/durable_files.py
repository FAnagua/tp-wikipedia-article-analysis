"""Small file operations shared by persistent query progress stores."""
import json
import os
import tempfile


def sync_directory(directory):
    fd = os.open(directory, os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def append_jsonl(path, event, value):
    created = not path.exists()
    with path.open('ab') as journal:
        journal.write((json.dumps([event, value]) + '\n').encode())
        journal.flush()
        os.fsync(journal.fileno())
    if created:
        sync_directory(path.parent)


def replay_jsonl(path, apply):
    """Replay complete events and discard an interrupted final write."""
    offset = 0
    with path.open('r+b') as journal:
        for line in journal:
            if not line.endswith(b'\n'):
                journal.truncate(offset)
                journal.flush()
                os.fsync(journal.fileno())
                break
            apply(*json.loads(line))
            offset += len(line)


def compact_closed_journal(path):
    """Keep a durable closed marker without retaining the processed payloads."""
    fd, temporary = tempfile.mkstemp(dir=path.parent, prefix='.closed-')
    try:
        with os.fdopen(fd, 'wb') as journal:
            journal.write(b'["closed", ""]\n')
            journal.flush()
            os.fsync(journal.fileno())
        os.replace(temporary, path)
        sync_directory(path.parent)
    finally:
        if os.path.exists(temporary):
            os.unlink(temporary)
