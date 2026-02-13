import os
from minio import Minio
from minio.error import S3Error


def upload_to_datalake():
    """
    Uploads generated data files to the MinIO data lake (Bronze layer).
    """
    # Connection Configuration from Environment Variables
    minio_host = os.environ.get("MINIO_HOST", "minio:9000")
    access_key = os.environ.get("MINIO_ROOT_USER", "admin")
    secret_key = os.environ.get("MINIO_ROOT_PASSWORD", "password123")

    client = Minio(
        minio_host,
        access_key=access_key,
        secret_key=secret_key,
        secure=False  # HTTP, not HTTPS
    )

    bucket_name = "lake"

    # Mapping Source File -> Target Path in MinIO
    uploads = [
        ("/opt/airflow/data/customers.csv", "bronze/customers/customers.csv"),
        ("/opt/airflow/data/transactions.json", "bronze/transactions/transactions.json")
    ]

    print(f"🌊 Connecting to MinIO at {minio_host}...")

    # Ensure bucket exists
    if not client.bucket_exists(bucket_name):
        print(f"⚠️ Bucket '{bucket_name}' not found. Creating it...")
        client.make_bucket(bucket_name)
    else:
        print(f"✅ Bucket '{bucket_name}' found.")

    # Upload Process
    for local_path, object_name in uploads:
        try:
            if not os.path.exists(local_path):
                print(f"❌ Source file not found: {local_path}")
                continue

            client.fput_object(
                bucket_name,
                object_name,
                local_path,
            )
            print(f"🚀 Uploaded: {local_path} -> {bucket_name}/{object_name}")

        except S3Error as err:
            print(f"❌ MinIO Error: {err}")
        except Exception as e:
            print(f"❌ Error: {e}")


if __name__ == "__main__":
    upload_to_datalake()