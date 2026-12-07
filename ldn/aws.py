from functools import lru_cache

import boto3
from obstore.auth.boto3 import Boto3CredentialProvider
from odc.stac import configure_s3_access

# Local: AWS_PROFILE (SSO)
# Argo: the workflow's service account
aws_session = boto3.Session()
s3_client = aws_session.client("s3")


@lru_cache(maxsize=1)
def get_credential_provider() -> Boto3CredentialProvider:
    """Lazily build the obstore credential provider.

    Deferred (not module-level) so importing ldn.aws doesn't require AWS
    credentials to be present - needed for contexts like the Docker build
    smoketest where no AWS identity exists yet. Cached since it's expensive
    to construct repeatedly and the session/credentials don't change at runtime.
    """
    return Boto3CredentialProvider(aws_session)


def configure_s3_access_profile():
    """Needs to be a function to be run before Dask workers are started. Running at module doesn't work."""
    configure_s3_access(requester_pays=True)
