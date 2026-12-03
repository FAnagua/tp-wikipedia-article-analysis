import os

class Config:
    def __init__(self):
        self.ID = int(os.environ["ID"])
        self.MOM_HOST = os.environ["MOM_HOST"]
        self.INPUT_QUEUE = os.environ["INPUT_QUEUE"]
        self.STOPWORDS_FILTER_AMOUNT = int(os.environ["STOPWORDS_FILTER_AMOUNT"])
        self.BATCH_SIZE = int(os.environ["BATCH_SIZE"])
        self.REDUCER_PREFIX = os.environ["REDUCER_PREFIX"]
        self.REDUCER_AMOUNT = int(os.environ["REDUCER_AMOUNT"])
        self.MAP_PREFIX = os.environ["MAP_PREFIX"]
        self.MAP_AMOUNT = int(os.environ["MAP_AMOUNT"])
        self.SELF_KEY = f"{self.MAP_PREFIX}_{self.ID}"
        self.ALL_KEYS = [f"{self.MAP_PREFIX}_{i}" for i in range(self.MAP_AMOUNT)]
