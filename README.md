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
