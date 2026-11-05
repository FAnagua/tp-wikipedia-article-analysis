# tp-wikipediaArticleAnalysis

## Convertir Parquet a CSV

Para unir todos los archivos `*.parquet` de `input/` en un único CSV compatible
con el cliente:

```sh
python3 -m pip install -r requirements.txt
python3 parquet_to_csv.py
```
## Generar compose

Genera el docker-compose.yaml. Ejemplo:

```sh
python3 generar_docker_compose.py --clients 1 --general-filters 3 --stopwords-filters 3 --downloaders 3 --word-maps 3 --word-reducers 3 --sums 3 --aggs 3 --average-joins 3 --average-filters 3 --total-word-sums 3
```

## Generar los resultados esperados

Desde la raíz del proyecto, instalá las dependencias indicadas arriba y descargá
las stopwords de NLTK. Luego ejecutá el cálculo serial con el mismo CSV que usa
el cliente:

```sh
python3 -m nltk.downloader stopwords
make serial
```

El script lee `input/wiki_sample.csv` y genera o reemplaza
`tests/expected/query_1.csv` hasta `query_5.csv`. Si usás otro CSV, pasá su ruta
como argumento: `python3 serial_execution.py ruta/al/archivo.csv`.

## Elegir escenario a correr

Permite seleccionar uno de los docker-compose.yaml predefinidos

```sh
make switch
```

## Comparar con la ejecución distribuida

Después de ejecutar el sistema y generar los CSV en `output/`, corré:

```sh
make test
```

El test compara el output de cada cliente con el expected obtenido de la ejecución serial. Marca
como error cualquier resultado sobrante o faltante. Ignora el orden de las filas.
En Q2 compara solo `name` y `url`, no verifica el contenido de la imagen, la URL ni la columna `image_path` del cliente.