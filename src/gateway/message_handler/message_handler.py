from common import message_protocol
import uuid
from enum import IntEnum 
import logging
import json

class TypeQuery(IntEnum):
    QUERY_1_2 = 1
    QUERY_3_4_5 = 2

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

    def _filter_fields(self, data, fields):
        return [
            {key: item[key] for key in fields if key in item}
            for item in data
        ]
    
    def _serialize_query_1_2(self, message):
        message_filtered = self._filter_fields(message, FIELDS_QUERY_1_2)
        return message_protocol.internal.serialize_batch([self.client_id, message_filtered])

    def _serialize_query_3_4_5(self, message):
        message_filtered = self._filter_fields(message, FIELDS_QUERY_3_4_5)
        return message_protocol.internal.serialize_batch([self.client_id, message_filtered])

    def serialize_queries(self, message, type_query: TypeQuery):
        self.total_count_messages += 1
        if type_query == TypeQuery.QUERY_1_2:
            return self._serialize_query_1_2(message)
        elif type_query == TypeQuery.QUERY_3_4_5:
            return self._serialize_query_3_4_5(message)
        else:
            raise ValueError(f"Invalid query type: {type_query}")

    def serialize_eof_message(self, message):
        return message_protocol.internal.serialize_eof([self.client_id, self.total_count_messages])

    # def deserialize_result_message(self, message):
    #     command, [client_id, top_fruit] = message_protocol.internal.deserialize(message)
        
        
    #     if command == message_protocol.internal.Command.TOP and client_id == self.client_id:
    #         return top_fruit

    #     return None