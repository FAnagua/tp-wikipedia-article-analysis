import os

class Config:
    def __init__(self):
        self.ID = int(os.environ["ID"])
        self.MOM_HOST = os.environ["MOM_HOST"]
        self.INPUT_QUEUE_DOWNLOADER = f'{os.environ["INPUT_QUEUE_DOWNLOADER"]}_{self.ID}'
        self.OUTPUT_QUEUE_RESULTS = os.environ["OUTPUT_QUEUE_RESULTS"]
        #self.max_retries = int(os.getenv("MAX_RETRIES", 3))
        #int(os.getenv("TIMEOUT", 30))
        self.DOWNLOADER_AMOUNT = int(os.environ["DOWNLOADER_AMOUNT"])
        self.GENERAL_FILTER_AMOUNT = int(os.environ["GENERAL_FILTER_AMOUNT"])
        self.DOWNLOADER_PREFIX = os.environ["DOWNLOADER_PREFIX"]
        self.SELF_KEY = f"{self.DOWNLOADER_PREFIX}_{self.ID}"
        self.ALL_KEYS = [f"{self.DOWNLOADER_PREFIX}_{i}" for i in range(self.DOWNLOADER_AMOUNT)]
        self.TIMEOUT = 30
        self.HEADERS = {
            "User-Agent": "Downloader/1.0 (contacto: tu-email@gmail.com)"
        }
