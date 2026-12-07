import boto3
from odc.stac import configure_s3_access

# Local: AWS_PROFILE (SSO)
# Argo: the workflow's service account
aws_session = boto3.Session()
s3_client = aws_session.client("s3")


def configure_s3_access_profile():
    """Needs to be a function to be run before Dask workers are started. Running at module doesn't work."""
    configure_s3_access(requester_pays=True)
