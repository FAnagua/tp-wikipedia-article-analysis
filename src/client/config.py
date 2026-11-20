import os

class Config:
    def __init__(self):
        self.INPUT_DIR = os.environ.get("INPUT_DIR", "/input")
        max_files = os.environ.get("MAX_INPUT_FILES")
        self.MAX_INPUT_FILES = int(max_files) if max_files else None
        self.OUTPUT_FILE_Q1 = os.environ["OUTPUT_FILE_Q1"]
        self.OUTPUT_FILE_Q2 = os.environ["OUTPUT_FILE_Q2"]
        self.OUTPUT_FILE_Q3 = os.environ["OUTPUT_FILE_Q3"]
        self.OUTPUT_FILE_Q4 = os.environ["OUTPUT_FILE_Q4"]
        self.OUTPUT_FILE_Q5 = os.environ["OUTPUT_FILE_Q5"]
        self.PATH_TO_IMAGES = os.environ["PATH_TO_IMAGES"]
        self.OUTPUT_CONFIGS = {
            1: {
                "path": f"{self.OUTPUT_FILE_Q1}",
                "fieldnames": ["date_modified", "url"],
            },
            2: {
                "path": f"{self.OUTPUT_FILE_Q2}",
                "fieldnames": ["name", "url", "image_path"],
            },
            3: {
                "path": f"{self.OUTPUT_FILE_Q3}",
                "fieldnames": ["shared_word"],
            },
            4: {
                "path": f"{self.OUTPUT_FILE_Q4}",
                "fieldnames": ["word", "amount"],
            },
            5: {
                "path": f"{self.OUTPUT_FILE_Q5}",
                "fieldnames": ["url", "word_count"],
            },
        }
        self.SERVER_HOST = os.environ["SERVER_HOST"]
        self.SERVER_PORT = int(os.environ["SERVER_PORT"])
        self.BATCH_SIZE = int(os.environ["BATCH_SIZE"])
        #le pongo 1 en vez de 5 para ir probandolo
        self.EXPECTED_QUERYS = int(os.environ.get("EXPECTED_QUERYS", "5"))
