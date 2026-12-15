"""Which bucket, prefix and credentials a store URI means."""

from botocore import UNSIGNED

from rayferry.backends.s3 import S3
from rayferry.meta import Spec


def test_anonymous_s3_uri_reads_a_public_bucket_unsigned() -> None:
    public = S3(Spec("s3://anonymous@ray-example-data/imagenet"))
    assert (public.bucket, public.prefix) == ("ray-example-data", "imagenet")
    assert public.endpoint == "s3://ray-example-data"
    assert public.client.meta.config.signature_version is UNSIGNED
    by_option = S3(Spec("s3://ray-example-data/imagenet", (("anonymous", "true"),)))
    assert by_option.client.meta.config.signature_version is UNSIGNED

    mine = S3(Spec("s3://my-bucket/data"))
    assert mine.bucket == "my-bucket" and not mine.anonymous
    assert mine.client.meta.config.signature_version is not UNSIGNED
    # Our identity's access to a public bucket is unchecked, so copies from it are streamed.
    assert not mine.can_copy_from(public) and mine.can_copy_from(S3(Spec("s3://other/x")))
