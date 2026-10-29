from enum import IntEnum

class ExternalCommand(IntEnum):
    """External commands that can be sent to the system."""
    CMD_BATCH= 0X01
    CMD_EOF = 0X02
    CMD_ACK= 0X03
    # ACA TENDRIA QUE IR LOS COMANDOS DE CADA QUIERY EN RESPUETA, (VER LUEGO)
    CMD_RESULTS_QUERY_1 = 0X04
    CMD_END_Q1 = 0X05
    CMD_RESULTS_QUERY_2 = 0X06
    CMD_END_Q2 = 0X07

class InternalCommand(IntEnum):
    CMD_BATCH= 0X01
    CMD_EOF= 0X02
    CMD_RESULTS_QUERY_1= 0X03
    CMD_END_Q1 = 0X04
    CMD_RESULTS_QUERY_2 = 0X05
    CMD_END_Q2 = 0X06
    # CHECK_EOF_READINESS = 0X03
    # CHECK_EOF_RESPONSE = 0X04
    # CHECK_EOF_CONFIRM = 0X05
    # PARCIAL_TOP = 0X06
    # TOP = 0X07
