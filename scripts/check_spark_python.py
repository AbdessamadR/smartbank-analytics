import pyspark
import great_expectations
from importlib.metadata import version
print("PySpark runtime:", pyspark.__version__)
print("PySpark source:", pyspark.__file__)
print("Great Expectations:", version("great_expectations"))
