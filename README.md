Markdown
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
`gs://[TU_BUCKET]/raw/FactOnlineSales.csv`

### 2. Limpieza y Transformación Distribuida (PySpark)
Para garantizar la escalabilidad ante millones de registros, se provisionó un clúster en **Dataproc** (1 Master, 2 Workers). Mediante un script de PySpark, se filtraron las transacciones inconsistentes y se cargó la data limpia directamente a BigQuery mediante su conector nativo.

```python
from pyspark.sql import SparkSession
from pyspark.sql.functions import col

# Inicialización con el conector de BigQuery
spark = SparkSession.builder \
    .appName("ETL-Ventas-Online") \
    .config("spark.jars.packages", "com.google.cloud.spark:spark-bigquery-with-dependencies_2.12:0.30.0") \
    .getOrCreate()

spark.conf.set("temporaryGcsBucket", "tu-bucket-temporal")

# Lectura desde GCS y limpieza
df_ventas = spark.read.csv("gs://tu-bucket/raw/FactOnlineSales.csv", header=True, inferSchema=True)
df_limpio = df_ventas.filter(col("SalesQuantity") > 0)

# Escritura directa en BigQuery
df_limpio.write \
    .format("bigquery") \
    .option("table", "tu_proyecto.CONTOSO.fact_online_sales_pyspark") \
    .mode("overwrite") \
    .save()
3. Modelado Analítico en el Data Warehouse (BigQuery)
Se implementó un modelo Copo de Nieve (Snowflake) que posteriormente fue aplanado en una Vista OBT (One Big Table). Esta decisión técnica delega el procesamiento pesado (JOINs) a BigQuery, optimizando los tiempos de carga en la herramienta de BI.

Además, se manejaron los valores huérfanos utilizando COALESCE para mantener la integridad visual del negocio:

SQL
CREATE OR REPLACE VIEW `tu_proyecto.CONTOSO.ventas_online` AS
SELECT 
  f.*, 
  d.CalendarYear, 
  g.CityName, 
  g.RegionCountryName, 
  c.Gender, 
  c.FirstName, 
  c.LastName,
  p.ProductName, 
  COALESCE(s.ProductSubcategoryName, 'Sin Subcategoría') AS ProductSubcategoryName, 
  COALESCE(ca.ProductCategoryName, 'Sin Categoría') AS ProductCategoryName
FROM `tu_proyecto.CONTOSO.fact_online_sales_pyspark` as f
LEFT JOIN `tu_proyecto.CONTOSO.dim_date` as d ON f.DateKey = d.DateKey
LEFT JOIN `tu_proyecto.CONTOSO.dim_customer` as c ON f.CustomerKey = c.CustomerKey
LEFT JOIN `tu_proyecto.CONTOSO.dim_geography` as g ON c.GeographyKey = g.GeographyKey
LEFT JOIN `tu_proyecto.CONTOSO.dim_product` as p ON f.ProductKey = p.ProductKey
LEFT JOIN `tu_proyecto.CONTOSO.dim_product_subcategory` as s ON s.ProductSubcategoryKey = p.ProductSubcategoryKey
LEFT JOIN `tu_proyecto.CONTOSO.dim_product_category` as ca ON ca.ProductCategoryKey = s.ProductCategoryKey;
📊 Visualización de Datos e Insights (Looker Studio)
Se construyó un dashboard ejecutivo en modo oscuro conectado directamente a la vista de BigQuery, estructurado para responder preguntas clave del negocio.

(Nota: Reemplaza este texto con la captura de pantalla de tu dashboard usando ![Dashboard](ruta_imagen.jpg))

Indicadores y Gráficos Principales:

KPIs Globales: Seguimiento de Ingresos Totales, Unidades Vendidas y Países con Presencia.

Ticket Promedio: Métrica calculada dinámicamente (SUM(SalesAmount) / SUM(SalesQuantity)).

Distribución Geográfica: Mapa de burbujas destacando el volumen de ventas en EE. UU., Europa y Oceanía.

Análisis Demográfico y de Catálogo: Gráficos de barras optimizados para lectura rápida comparando ventas por género y categoría.

Tendencia Temporal: Análisis de estacionalidad mes a mes para detectar picos y caídas históricas.

🎯 Impacto y Conclusiones
La arquitectura construida permite procesar grandes volúmenes de datos superando las limitaciones de herramientas locales.

La implementación de una vista centralizada en BigQuery evitó acoplamientos costosos en Looker Studio, demostrando una sólida comprensión entre la capa de ingeniería de datos y la capa de negocio (BI).
