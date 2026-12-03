import os

class Config:
    def __init__(self):
        self.ID = int(os.environ["ID"])
        self.MOM_HOST = os.environ["MOM_HOST"]
        self.INPUT_QUEUE_QUERY_1_2 = f'{os.environ["INPUT_QUEUE_QUERY_1_2"]}_{self.ID}'
        self.OUTPUT_QUEUE_RESULTS = os.environ["OUTPUT_QUEUE_RESULTS"]
        self.OUTPUT_QUEUE_DOWNLOADER = os.environ["OUTPUT_QUEUE_DOWNLOADER"]
        self.DOWNLOADER_AMOUNT = int(os.environ["DOWNLOADER_AMOUNT"])
        self.GENERAL_FILTER_AMOUNT = int(os.environ["GENERAL_FILTER_AMOUNT"])
        self.GENERAL_FILTER_PREFIX = os.environ["GENERAL_FILTER_PREFIX"]
        self.SELF_KEY = f"{self.GENERAL_FILTER_PREFIX}_{self.ID}"
        self.ALL_KEYS = [f"{self.GENERAL_FILTER_PREFIX}_{i}" for i in range(self.GENERAL_FILTER_AMOUNT)]