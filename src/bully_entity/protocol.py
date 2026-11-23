from enum import Enum
from typing import Optional, Tuple


class CmdType(str, Enum):
    ELECTION = "ELECTION"
    OK = "OK"
    COORDINATOR = "COORDINATOR"
    ACK = "ACK"
    PING = "PING"
    PONG = "PONG"


def encode_message(cmd: CmdType, sender_id: int, payload: str = "") -> bytes:
    if payload:
        line = f"{cmd.value}|{sender_id}:{payload}\n"
    else:
        line = f"{cmd.value}|{sender_id}\n"
    return line.encode("utf-8")


def decode_message(raw: bytes) -> Optional[Tuple[CmdType, int, str]]:
    text = raw.decode("utf-8", errors="replace").strip()
    if not text or "|" not in text:
        return None

    cmd_str, rest = text.split("|", 1)
    try:
        cmd = CmdType(cmd_str)
    except ValueError:
        return None

    if ":" in rest:
        sender_str, payload = rest.split(":", 1)
    else:
        sender_str, payload = rest, ""

    try:
        sender_id = int(sender_str)
    except ValueError:
        return None

    return cmd, sender_id, payload