import csv
import sys
import ast
csv.field_size_limit(sys.maxsize)


class CsvReader:
    def __init__(self, filename, batch_size):
        self.filename = filename
        self.batch_size = batch_size

    def _normalize_row(self, row):
        normalized = {
                    key: value if value != "" else None
                    for key, value in row.items()
                }

        # Normalizar idioma
        idioma = normalized.get("in_language")

        if isinstance(idioma, str):
            try:
                idioma = ast.literal_eval(idioma)
            except (ValueError, SyntaxError):
                idioma = None

        if isinstance(idioma, dict):
            normalized["in_language"] = idioma.get("identifier")
        else:
            normalized["in_language"] = None

        # Normalizar image solo quiero content_url

        image = normalized.get("image")

        if isinstance(image, str):
            try:
                image = ast.literal_eval(image)
            except (ValueError, SyntaxError):
                image = None

        if isinstance(image, dict):
            normalized["image"] = image.get("content_url")
        else:
            normalized["image"] = None

        return normalized

    def __iter__(self):
        #estoy_en = 1
        with open(self.filename, newline="", encoding="utf-8") as file:
            reader = csv.DictReader(file)
            batch = []

            #next(reader, None)  # Saltar encabezado si uso reader , en el caso de DictReader no hace falta

            for row in reader:
                #print(json.dumps(row, indent=4, ensure_ascii=False)) Para printear bonito el diccionario con los datos de la fila
                #break

                # print(f"Estoy en la fila: {estoy_en}")
                # estoy_en += 1

                # if estoy_en == 610:
                #     for i, field in enumerate(row):
                #         print(f"Campo {i}: {len(field)} caracteres")
                #         print(f"Contenido del campo {i}: {field}")
                    # break        
                batch.append(self._normalize_row(row))

                if len(batch) == self.batch_size:
                    yield batch
                    batch = []

            if batch:
                yield batch

# python3.14 main.py 
# Traceback (most recent call last):
#   File "/home/facu/Escritorio/Distribuidos1/Tp_grupal/tp-wikipedia-article-analysis/src/client/main.py", line 40, in <module>
#     main()
#     ~~~~^^
#   File "/home/facu/Escritorio/Distribuidos1/Tp_grupal/tp-wikipedia-article-analysis/src/client/main.py", line 30, in main
#     for batch in csv_reader:
#                  ^^^^^^^^^^
#   File "/home/facu/Escritorio/Distribuidos1/Tp_grupal/tp-wikipedia-article-analysis/src/client/reader.py", line 15, in __iter__
#     for row in reader:
#                ^^^^^^
# _csv.Error: field larger than field limit (131072)

