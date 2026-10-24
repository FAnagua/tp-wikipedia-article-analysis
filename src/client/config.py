import os

class Config:
    def __init__(self):
        self.INPUT_FILE = os.environ["INPUT_FILE"]
        self.OUTPUT_FILE = os.environ["OUTPUT_FILE"]
        self.SERVER_HOST = os.environ["SERVER_HOST"]
        self.SERVER_PORT = int(os.environ["SERVER_PORT"])
        self.BATCH_SIZE = int(os.environ["BATCH_SIZE"])
        self.EXPECTED_QUERYS = 5