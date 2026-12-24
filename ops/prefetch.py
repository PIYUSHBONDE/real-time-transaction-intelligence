"""Resolve Maven dependencies during the image build for offline runtime startup."""

import subprocess
from pathlib import Path


PACKAGES = "io.delta:delta-spark_2.12:3.3.2,org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.7"
ivy = Path("/opt/txintel/ivy")
ivy.mkdir(parents=True, exist_ok=True)
settings = ivy / "settings.xml"
settings.write_text('''<ivysettings>
  <settings defaultResolver="central"/>
  <resolvers><ibiblio name="central" m2compatible="true" root="https://repo.maven.apache.org/maven2/"/></resolvers>
</ivysettings>''')
smoke = ivy / "resolve.py"
smoke.write_text("from pyspark.sql import SparkSession\ns = SparkSession.builder.getOrCreate()\ns.stop()\n")
subprocess.run([
    "spark-submit", "--master", "local[1]", "--driver-memory", "512m",
    "--conf", f"spark.jars.ivy={ivy}", "--conf", f"spark.jars.ivySettings={settings}",
    "--packages", PACKAGES, str(smoke),
], check=True)
