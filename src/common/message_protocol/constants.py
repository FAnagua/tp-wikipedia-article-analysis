from enum import IntEnum

class ExternalCommand(IntEnum):
    """External commands that can be sent to the system."""
    CMD_BATCH= 0X01
    CMD_EOF = 0X02
    CMD_ACK= 0X03
    CMD_RESULTS_QUERY_1 = 0X04
    CMD_END_Q1 = 0X05
    CMD_RESULTS_QUERY_2 = 0X06
    CMD_END_Q2 = 0X07
    CMD_RESULTS_QUERY_4 = 0X0A
    CMD_END_Q4 = 0X0B
    CMD_RESULTS_QUERY_3 = 0X08
    CMD_END_Q3 = 0X09
    CMD_RESULTS_QUERY_5 = 0X0C
    CMD_END_Q5 = 0X0D

class InternalCommand(IntEnum):
    CMD_BATCH= 0X01
    CMD_EOF= 0X02
    CMD_RESULTS_QUERY_1= 0X03
    CMD_END_Q1 = 0X04
    CMD_RESULTS_QUERY_2 = 0X05
    CMD_END_Q2 = 0X06
    CMD_RESULTS_QUERY_3 = 0X07
    CMD_END_Q3 = 0X08
    CMD_RESULTS_QUERY_4 = 0X09
    CMD_END_Q4 = 0X0A
    CMD_RESULTS_QUERY_5 = 0X0B
    CMD_END_Q5 = 0X0C
    CMD_AVERAGE = 0X0D # este es para hacer el broadcaste del average
