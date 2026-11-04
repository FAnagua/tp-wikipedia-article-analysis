import json
import base64
from . import constants



def serialize_batch(message):
    return json.dumps([constants.InternalCommand.CMD_BATCH, message]).encode("utf-8")

def serialize_eof(message):
    return json.dumps([constants.InternalCommand.CMD_EOF, message]).encode("utf-8")

def serialize_results_query_1(message):
    return json.dumps([constants.InternalCommand.CMD_RESULTS_QUERY_1, message]).encode("utf-8")

def serialize_end_q1(client_id):
    return json.dumps([constants.InternalCommand.CMD_END_Q1, [client_id]]).encode("utf-8")

def serialize_control_message(message):
    return json.dumps(message).encode("utf-8")

def serialize_average_broadcast(message):
    return json.dumps([constants.InternalCommand.CMD_AVERAGE, message]).encode("utf-8")

def serialize_results_query_2(client_id, results):
    for result in results:
        result["image"] = base64.b64encode(result["image"]).decode("ascii") #if result["image"] else None  # Encode the image content to base64
    return json.dumps([constants.InternalCommand.CMD_RESULTS_QUERY_2, [client_id, results]]).encode("utf-8")

def serialize_end_q2(client_id):
    return json.dumps([constants.InternalCommand.CMD_END_Q2, [client_id]]).encode("utf-8")

def serialize_results_query_4(message):
    return json.dumps([constants.InternalCommand.CMD_RESULTS_QUERY_4, message]).encode("utf-8")

def serialize_results_query_3(message):
    return json.dumps([constants.InternalCommand.CMD_RESULTS_QUERY_3, message]).encode("utf-8")

def serialize_end_q3(client_id):
    return json.dumps([constants.InternalCommand.CMD_END_Q3, [client_id]]).encode("utf-8")

# def serialize_check_eof_readiness(message):
#     return json.dumps([Command.CHECK_EOF_READINESS, message]).encode("utf-8")

def serialize_end_q4(client_id):
    return json.dumps([constants.InternalCommand.CMD_END_Q4, [client_id]]).encode("utf-8")

def serialize_results_query_5(message):
    return json.dumps([constants.InternalCommand.CMD_RESULTS_QUERY_5, message]).encode("utf-8")

def serialize_end_q5(client_id):
    return json.dumps([constants.InternalCommand.CMD_END_Q5, [client_id]]).encode("utf-8")

def deserialize(message):
    return json.loads(message.decode("utf-8"))