# tp-wikipediaArticleAnalysis

## Convertir Parquet a CSV

Para unir todos los archivos `*.parquet` de `input/` en un único CSV compatible
con el cliente:

```sh
python3 -m pip install -r requirements.txt
python3 parquet_to_csv.py
```

El resultado se guarda en `input/wiki_sample.csv`, reemplazándolo si ya existe.
El script lee por lotes,
conserva todas las columnas y serializa los campos anidados de manera que
`CsvReader` pueda interpretar `in_language` e `image`. El archivo generado
coincide con `INPUT_FILE=/input/wiki_sample.csv` en `docker-compose.yaml`.

## Generar los resultados esperados

Desde la raíz del proyecto, instalá las dependencias indicadas arriba y descargá
las stopwords de NLTK. Luego ejecutá el cálculo serial con el mismo CSV que usa
el cliente:

```sh
python3 -m nltk.downloader stopwords
python3 serial_execution.py
```

El script lee `input/wiki_sample.csv` y genera o reemplaza
`tests/expected/query_1.csv` hasta `query_5.csv`. Si usás otro CSV, pasá su ruta
como argumento: `python3 serial_execution.py ruta/al/archivo.csv`.

## Comparar con la ejecución distribuida

Después de ejecutar el sistema y generar los CSV en `output/`, corré:

```sh
python3 tests/run.py
```

El test compara cada `tests/expected/query_N.csv` con
`output/output_qN_0.csv`. Ignora el orden de las filas, pero verifica cuántas
veces aparece cada una. En Q2 compara solo `name` y `url`: no verifica la URL
de la imagen esperada ni la columna `image_path` del cliente.

El comando termina con código 0 si todos los archivos coinciden y con código 1
si hay diferencias o falta alguno. Por ahora el cliente solo genera Q1 y Q2,
así que Q3, Q4 y Q5 aparecerán como faltantes.
