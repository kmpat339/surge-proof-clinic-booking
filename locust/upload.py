"""Upload a results folder to S3: python3 upload.py <folder> <bucket> <key prefix>

Used by cloud.sh at the end of an in-region run; credentials come from the ECS task role.
"""

import os
import sys

import boto3


def main(folder, bucket, prefix):
    s3 = boto3.client("s3")
    count = 0
    for root, _, files in os.walk(folder):
        for name in files:
            path = os.path.join(root, name)
            key = f"{prefix}/{os.path.relpath(path, folder)}"
            s3.upload_file(path, bucket, key)
            count += 1
    print(f"uploaded {count} files to s3://{bucket}/{prefix}")


if __name__ == "__main__":
    if len(sys.argv) != 4:
        sys.exit(__doc__)
    main(*sys.argv[1:])
