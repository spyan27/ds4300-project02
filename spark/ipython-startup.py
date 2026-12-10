import os
from IPython.core.magic import register_cell_magic
from pyspark.sql import SparkSession

# Kernels inherit PYSPARK_DRIVER_PYTHON=jupyter-lab; without removing it,
# `!spark-submit job.py` in a notebook launches another JupyterLab.
os.environ.pop("PYSPARK_DRIVER_PYTHON", None)
os.environ.pop("PYSPARK_DRIVER_PYTHON_OPTS", None)

@register_cell_magic
def sql(line, cell):
    return SparkSession.builder.getOrCreate().sql(cell).toPandas()

del sql, os
