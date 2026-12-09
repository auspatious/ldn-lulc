from odc.stac import configure_s3_access


def configure_s3_access_profile():
    """Needs to be a function to be run before Dask workers are started. Running at module doesn't work."""
    configure_s3_access(requester_pays=True)


def configure_s3_unsigned():
    """Read S3 without credentials, e.g. the Copernicus DEM's public bucket. Run before Dask workers are started."""
    configure_s3_access(aws_unsigned=True)
