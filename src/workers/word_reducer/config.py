import os

class Config:
    def __init__(self):
        self.ID = int(os.environ["ID"])
        self.MOM_HOST = os.environ["MOM_HOST"]
        self.OUTPUT_QUEUE= os.environ["OUTPUT_QUEUE"]
        self.REDUCER_PREFIX = os.environ["REDUCER_PREFIX"]
        self.REDUCER_AMOUNT = int(os.environ["REDUCER_AMOUNT"])
        self.MAP_AMOUNT = int(os.environ["MAP_AMOUNT"])
        self.SELF_KEY = f"{self.REDUCER_PREFIX}_{self.ID}"
        self.ALL_KEYS = [f"{self.REDUCER_PREFIX}_{i}" for i in range(self.REDUCER_AMOUNT)]
        #self.BATCH_SIZE = int(os.environ["BATCH_SIZE"])