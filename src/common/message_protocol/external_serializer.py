import json
import base64

UINT32_SIZE = 4
BOOL_SIZE = 1


def serialize_bool(u):
    return int(u).to_bytes(BOOL_SIZE, "big")


def deserialize_bool(b):
    return int.from_bytes(b, byteorder="big", signed=False)


def serialize_uint32(u):
    return u.to_bytes(UINT32_SIZE, "big")


def deserialize_uint32(b):
    return int.from_bytes(b, byteorder="big", signed=False)


def deserialize_string(b):
    return b.decode("utf-8")


def serialize_string(s):
    return s.encode("utf-8")


def serialize_batch(batch):
    batch_bytes = json.dumps(batch).encode("utf-8")
    return serialize_uint32(len(batch_bytes)) + batch_bytes


def deserialize_batch(b):
    return json.loads(b.decode("utf-8"))

def deserialize_batch_image(b):
    batch = json.loads(b.decode("utf-8"))
    for item in batch:
        if "image" in item and item["image"] is not None:
            item["image"] = base64.b64decode(item["image"].encode("ascii"))
    return batch