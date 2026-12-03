from common import message_protocol
from common.utils import filter_common
import uuid
from enum import IntEnum 
from common.utils.ids import root_message_id

# class TypeQuery(IntEnum):
#     QUERY_1_2 = 1
#     QUERY_3_4_5 = 2

FIELDS_QUERY_1_2 = {
    "date_modified",
    "image",
    "in_language",
    "name",
    "sections",
    "url",
}

FIELDS_QUERY_3_4_5 = {
    "abstract",
    "date_modified",
    "in_language",
    "url",
}


class MessageHandler:

    def __init__(self):
        self.client_id = str(uuid.uuid4())
        self.total_count_messages = 0
    
    def _serialize_query_1_2(self, message):
        message_filtered = filter_common.filter_fields(message, FIELDS_QUERY_1_2)
        return message_protocol.internal.serialize_batch([root_message_id(self.client_id, self.total_count_messages), message_filtered])

    def _serialize_query_3_4_5(self, message):
        message_filtered = filter_common.filter_fields(message, FIELDS_QUERY_3_4_5)
        return message_protocol.internal.serialize_batch([root_message_id(self.client_id, self.total_count_messages), message_filtered])

    def serialize_queries(self, message):
        self.total_count_messages += 1

        return (
            self._serialize_query_1_2(message),
            self._serialize_query_3_4_5(message)
        )

    def serialize_eof_message(self, message):
        return message_protocol.internal.serialize_eof([self.client_id, self.total_count_messages])
