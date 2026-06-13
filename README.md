# 🚀 Pipeline ELT en GCP: Análisis Global de Ventas (Modelo Contoso)

## 📌 Descripción del Proyecto
Este proyecto de portafolio demuestra la implementación de una arquitectura ELT (Extraction, Load, Transformation) completa utilizando el ecosistema de **Google Cloud Platform (GCP)**. 

El objetivo principal fue procesar un volumen masivo de datos de ventas (basado en la base de datos Contoso), realizar limpieza de datos mediante procesamiento distribuido y consolidar un modelo analítico eficiente para alimentar un dashboard ejecutivo interactivo.

---

## 🛠️ Stack Tecnológico y Arquitectura

El flujo de datos se diseñó aplicando buenas prácticas de ingeniería y análisis de datos en la nube:

* **Data Lake:** Google Cloud Storage (GCS)
* **Procesamiento Distribuido:** Google Cloud Dataproc (PySpark)
* **Data Warehouse:** Google BigQuery (Standard SQL)
* **Visualización (BI):** Looker Studio (Data Studio)

---

## ⚙️ Fases del Desarrollo

### 1. Extracción y Almacenamiento (Data Lake)
Se ingirieron los datos crudos en formato CSV (tabla de hechos y dimensiones) dentro de un bucket de **Cloud Storage** simulando un entorno de producción:
`gs://bucket-proyecto-sprint1/raw/FactOnlineSales.csv`

### 2. Limpieza y Transformación Distribuida (PySpark)
Para garantizar la escalabilidad ante millones de registros, se provisionó un clúster en **Dataproc** (1 Master, 2 Workers). Mediante un script automatizado en PySpark, se procesó la tabla de hechos para filtrar las transacciones inconsistentes (cantidades menores o iguales a cero) y se ejecutó la ingesta directa hacia el Data Warehouse aprovechando el conector nativo de BigQuery.
```python
from pyspark.sql import SparkSession
from pyspark.sql.functions import col

spark = SparkSession.builder \
    .appName("ETL-Ventas-Online") \
    .getOrCreate()

bucket_temporal = "bucket-proyecto-sprint1"
spark.conf.set("temporaryGcsBucket", bucket_temporal)

path_gcs = "gs://bucket-proyecto-sprint1/raw/FactOnlineSales.csv"
df_ventas = spark.read.csv(path_gcs, header=True, inferSchema=True)

df_limpio = df_ventas.filter(col("SalesQuantity") > 0)

df_limpio.write \
    .format("bigquery") \
    .option("table", "personal-projects-497114.CONTOSO.fact_online_sales") \
    .mode("overwrite") \
    .save()

print("¡Pipeline ejecutado con éxito en el clúster real!")
```

---
 
### 3. Carga Eficiente de Dimensiones (BigQuery UI)
Como buena práctica de optimización de costos en la nube (FinOps), se evitó el uso de clústeres para procesar tablas pequeñas y estáticas. Las dimensiones del modelo se ingirieron directamente a través de la interfaz nativa de BigQuery, aprovechando la detección automática de esquemas para:
* `dim_customer`
* `dim_product`
* `dim_product_category` y `subcategory`
* `dim_geography`
* `dim_date`

### 4. Modelado Analítico en el Data Warehouse (BigQuery)
Con todas las tablas en el ecosistema, se implementó un modelo **Copo de Nieve (Snowflake)** que posteriormente fue aplanado en una **Vista OBT (One Big Table)**. Esta decisión técnica delega el procesamiento pesado (JOINs) a BigQuery, optimizando los tiempos de carga en la herramienta de BI. 

Además, se manejaron los valores huérfanos utilizando la función `COALESCE` para mantener la integridad visual del negocio:

```sql
SELECT f.*, d.CalendarYear, g.CityName, g.RegionCountryName, c.Gender, c.FirstName, c.LastName,p.ProductName, p.ProductDescription, s.ProductSubcategoryName, ca.ProductCategoryName
FROM `personal-projects-497114.CONTOSO.fact_online_sales` as f

LEFT JOIN `personal-projects-497114.CONTOSO.dim_date` as d
ON f.DateKey = d.DateKey

LEFT JOIN `personal-projects-497114.CONTOSO.dim_customer` as c
ON f.CustomerKey = c.CustomerKey

LEFT JOIN `personal-projects-497114.CONTOSO.dim_geography` as g
ON c.GeographyKey = g.GeographyKey

LEFT JOIN `personal-projects-497114.CONTOSO.dim_product` as p
ON f.ProductKey = p.ProductKey

LEFT JOIN `personal-projects-497114.CONTOSO.dim_product_subcategory` as s
ON s.ProductSubcategoryKey = p.ProductSubcategoryKey

LEFT JOIN `personal-projects-497114.CONTOSO.dim_product_category` as ca
ON ca.ProductCategoryKey = s.ProductCategoryKey
```

---

## 📊 Visualización de Datos e Insights (Looker Studio)
https://datastudio.google.com/reporting/04540e1a-1a1a-4928-b95f-935f6b1ee057
Se construyó un dashboard ejecutivo en modo oscuro conectado directamente a la vista de BigQuery, estructurado para responder preguntas clave del negocio de manera inmediata.

*<img width="896" height="673" alt="Dashboard-ventasOnline-Electronics" src="https://github.com/user-attachments/assets/8f629014-5f0a-4083-8dea-9f6986ce7db5" />
*

**Indicadores y Gráficos Principales:**
* **KPIs Globales:** Seguimiento de Ingresos Totales, Unidades Vendidas y Países con Presencia.
* **Ticket Promedio:** Métrica calculada dinámicamente (`SUM(SalesAmount) / SUM(SalesQuantity)`).
* **Distribución Geográfica:** Mapa de burbujas destacando el volumen de ventas en EE. UU., Europa y Oceanía.
* **Análisis Demográfico y de Catálogo:** Gráficos de barras optimizados para lectura rápida comparando ventas por género y categoría.
* **Tendencia Temporal:** Análisis de estacionalidad mes a mes para detectar picos y caídas históricas.

---

## 🎯 Impacto y Conclusiones
* La arquitectura construida permite procesar grandes volúmenes de datos superando ampliamente las limitaciones de herramientas de escritorio convencionales.
* Evitar clústeres para tablas dimensionales redujo el consumo innecesario de cuotas.
* La implementación de una vista centralizada en BigQuery evitó acoplamientos costosos en Looker Studio, demostrando una sólida comprensión técnica de las capas de datos y visualización (BI).
