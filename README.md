# tp-wikipediaArticleAnalysis

## Entrada del cliente

El cliente busca archivos `*.parquet` del input y sus subcarpetas, y los lee
por lotes. Identifica los archivos en inglés (`en`) y francés (`fr`) y alterna
uno de cada idioma, empezando por inglés. Por defecto procesa todos. Para limitar
la cantidad de archivos al iniciar Compose:

```sh
MAX_INPUT_FILES=2 make up
```

Con `MAX_INPUT_FILES=2`, elige un archivo de cada idioma si ambos existen.
`make up` elimina los outputs anteriores antes de iniciar los
contenedores nuevos.

## Logs

`make up` usa `LOG_LEVEL=INFO` por defecto: muestra arranques, EOF y fin de consultas.
`DEBUG` agrega detalle de conexiones y procesamiento; `WARNING` muestra avisos y
errores, y `ERROR` solo errores. Por ejemplo:

```sh
LOG_LEVEL=DEBUG make up
```

RabbitMQ configura sus logs por separado en `src/Rabbitmq/Dockerfile`.

## Generar compose

Genera el docker-compose.yaml. Ejemplo:

```sh
python3 generar_docker_compose.py --clients 1 --general-filters 3 --stopwords-filters 3 --downloaders 3 --word-maps 3 --word-reducers 3 --sums 3 --aggs 3 --average-joins 3 --average-filters 3 --total-word-sums 3 --watchdogs 3
```

## Generar los resultados esperados

Desde la raíz del proyecto, instalá las dependencias y descargá las stopwords
de NLTK. La ejecución serial lee los mismos Parquet y respeta `MAX_INPUT_FILES`:

```sh
python3 -m pip install -r requirements.txt
python3 -m nltk.downloader stopwords
MAX_INPUT_FILES=2 make serial
```

Si se omite `MAX_INPUT_FILES`, procesa todos los Parquet.

## Elegir escenario a correr

Permite seleccionar uno de los docker-compose.yaml predefinidos

```sh
make switch
```

## Inyectar fallas con Chaos Monkey

Desde la raíz se puede levantar con dos opciones:

```sh
make up        # Sin Chaos Monkey
make up-chaos  # Con Chaos Monkey
```

En `chaos/chaos.yaml` se indican los servicios a testear, el
intervalo y el máximo de contenedores por ronda.
Por defecto, cada 25 segundos sortea un servicio que esté corriendo
y le envía `SIGKILL`.

## Comparar con la ejecución distribuida

Después de ejecutar el sistema y generar los CSV en `output/`, corré:

```sh
make test
```

El test compara el output de cada cliente con el expected obtenido de la ejecución serial. Marca
como error cualquier resultado sobrante o faltante. Ignora el orden de las filas.
En Q2 compara solo `name` y `url`, no verifica el contenido de la imagen, la URL ni la columna `image_path` del cliente.
