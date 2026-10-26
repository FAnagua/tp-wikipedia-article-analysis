import os

class Config:
    ID = int(os.environ["ID"])
    MOM_HOST = os.environ["MOM_HOST"]
    INPUT_QUEUE_QUERY_1_2 = os.environ["INPUT_QUEUE_QUERY_1_2"]
    OUTPUT_QUEUE_RESULTS = os.environ["OUTPUT_QUEUE_RESULTS"]
    OUTPUT_QUEUE_DOWNLOADER = os.environ["OUTPUT_QUEUE_DOWNLOADER"]
    GENERAL_FILTER_AMMOUNT = int(os.environ["GENERAL_FILTER_AMMOUNT"])
    GENERAL_FILTER_PREFIX = os.environ["GENERAL_FILTER_PREFIX"]