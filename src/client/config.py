import os

class Config:
    def __init__(self):
        self.INPUT_FILE = os.environ["INPUT_FILE"]
        self.OUTPUT_FILE = os.environ["OUTPUT_FILE"]
        self.SERVER_HOST = os.environ["SERVER_HOST"]
        self.SERVER_PORT = int(os.environ["SERVER_PORT"])
        self.BATCH_SIZE = int(os.environ["BATCH_SIZE"])
        #le pongo 1 en vez de 5 para ir probandolo
        self.EXPECTED_QUERYS = int(os.environ.get("EXPECTED_QUERYS", "1"))