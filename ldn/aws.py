from odc.stac import configure_s3_access


def configure_s3_requester_pays():
    """Needed to read Landsat. Run before Dask workers are started."""
    configure_s3_access(requester_pays=True)


def configure_s3_unsigned():
    """Read S3 without credentials, e.g. the Copernicus DEM's public bucket. Run before Dask workers are started."""
    configure_s3_access(aws_unsigned=True)
