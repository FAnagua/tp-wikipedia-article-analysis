import os

class Config:
    def __init__(self):
        self.ID = int(os.environ["ID"])
        self.MOM_HOST = os.environ["MOM_HOST"]
        self.INPUT_QUEUE_DOWNLOADER = os.environ["INPUT_QUEUE_DOWNLOADER"]
        self.OUTPUT_QUEUE_RESULTS = os.environ["OUTPUT_QUEUE_RESULTS"]
        #self.max_retries = int(os.getenv("MAX_RETRIES", 3))
        #int(os.getenv("TIMEOUT", 30))
        self.DOWNLOADER_AMMOUNT = int(os.environ["DOWNLOADER_AMMOUNT"])
        self.DOWNLOADER_PREFIX = os.environ["DOWNLOADER_PREFIX"]
        self.TIMEOUT = 30
        self.HEADERS = {
            "User-Agent": "Downloader/1.0 (contacto: tu-email@gmail.com)"
        }
