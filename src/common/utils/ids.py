SEPARATOR = ":"

def root_message_id(client_id, message_count) -> str:
    return f"{client_id}{SEPARATOR}{message_count}"

def shard_message_id(client_id , root_message_id, message_index) -> str:
    return f"{client_id}{SEPARATOR}{root_message_id}{SEPARATOR}{message_index}"

def separate_message_id(message_id: str):
    parts = message_id.split(SEPARATOR)
    if len(parts) == 2:
        return parts[0], parts[1]
    elif len(parts) == 3:
        return parts[0], parts[1], parts[2]