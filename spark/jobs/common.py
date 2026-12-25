"""Utilitaires communs aux jobs Spark : session Delta Lake sur MinIO (S3A)."""
import os

from pyspark.sql import SparkSession


def lakehouse_root() -> str:
    bucket = os.environ.get("LAKEHOUSE_BUCKET", "lakehouse")
    return f"s3a://{bucket}"


def get_spark(app_name: str, master: str = None, extra=None) -> SparkSession:
    if master is None:
        master = os.environ.get("SPARK_MASTER", "local[*]")
    endpoint = os.environ.get("S3_ENDPOINT") or os.environ.get("MINIO_ENDPOINT", "http://localstack:4566")
    ak = os.environ.get("AWS_ACCESS_KEY_ID", "minioadmin")
    sk = os.environ.get("AWS_SECRET_ACCESS_KEY", "minioadmin")
    driver_mem = os.environ.get("SPARK_DRIVER_MEMORY", "2g")

    builder = (
        SparkSession.builder.appName(app_name)
        .master(master)
        .config("spark.driver.memory", driver_mem)
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.hadoop.fs.s3a.endpoint", endpoint)
        .config("spark.hadoop.fs.s3a.access.key", ak)
        .config("spark.hadoop.fs.s3a.secret.key", sk)
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
        .config("spark.hadoop.fs.s3a.aws.credentials.provider",
                "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider")
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.databricks.delta.schema.autoMerge.enabled", "false")
    )
    # jars supplementaires (connecteur Kafka, Delta, driver JDBC) —
    # utilises quand les jobs tournent hors de l'image Spark (hote)
    jars_dir = os.environ.get("AML_JARS_DIR")
    if jars_dir:
        import glob
        jars = ",".join(glob.glob(os.path.join(jars_dir, "*.jar")))
        if jars:
            builder = builder.config("spark.jars", jars)
    # confs supplementaires via SPARK_EXTRA_CONF="k=v,k=v" (hote Windows :
    # shuffle reduit, repertoire local, etc.)
    extra_conf = os.environ.get("SPARK_EXTRA_CONF", "")
    if extra_conf:
        for pair in extra_conf.split(","):
            if "=" in pair:
                k, v = pair.split("=", 1)
                builder = builder.config(k.strip(), v.strip())
    if extra:
        for k, v in extra.items():
            builder = builder.config(k, v)
    return builder.getOrCreate()


def kafka_bootstrap() -> str:
    return os.environ.get("KAFKA_BOOTSTRAP", "kafka:29092")
