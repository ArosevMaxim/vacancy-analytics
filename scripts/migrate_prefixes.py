from dotenv import load_dotenv

from vacancy_analytics.storage import RAW_BUCKET, list_keys, make_s3_client

RENAMES = {"ats/": "jobs/", "ats_boards/": "boards/"}


def main() -> None:
    load_dotenv()
    s3 = make_s3_client()
    for old_prefix, new_prefix in RENAMES.items():
        for key in list_keys(s3, old_prefix):
            new_key = new_prefix + key[len(old_prefix) :]
            s3.copy_object(
                Bucket=RAW_BUCKET,
                Key=new_key,
                CopySource={"Bucket": RAW_BUCKET, "Key": key},
            )
            s3.delete_object(Bucket=RAW_BUCKET, Key=key)
            print(f"{key} -> {new_key}")


if __name__ == "__main__":
    main()