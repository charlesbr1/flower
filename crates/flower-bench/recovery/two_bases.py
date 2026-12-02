#!/usr/bin/env python3
"""Select both sides of a deletion from a later full base, without a manual tick."""
import argparse
import contextlib
import secrets
from concurrent.futures import ThreadPoolExecutor
import json
from pathlib import Path
import shutil
import tempfile

from drill import Archive
from exercise import Members


def run(binary, guest, root, backup_url=None, s3_env=None):
    source = Members(binary,root/"source",3)
    source.env.update(s3_env or {})
    archive = Archive(binary,root,source.env,backup_url)
    source.options += ["--multi-group-recovery",*archive.store_args,
                       "--keystore",str(archive.key),"--kek-file",str(archive.kek)]
    try:
        source.start()
        source.create(2,guest)
        source.mutate("bank0","add",{"name":"balance","by":100},"fund")
        source.mutate("bank0","put",{"id":"document","text":"original"},"put")
        archive.run("create","--endpoint",source.url(0),"--point","a"*32)
        assert source.transfer_lost_reply("payment",17)["value"]==[83,17]
        source.mutate("bank1","put",{"id":"audit","text":"legitimate"},"add-audit")
        deleted=source.mutate("bank0","remove","document","delete")["position"]
        second=archive.run("create","--endpoint",source.url(0),"--point","b"*32)
        assert second["previous_base_indices"] is not None, second
    finally:
        source.stop()
    shutil.rmtree(source.root)
    assert archive.run("status")["latest"]["token"] == second["token"]
    for selector, present in [("--before",True),("--through",False)]:
        replacement=Members(binary,root/selector[2:],3,restored=True)
        peers=replacement.root/"peers.json"
        peers.write_text(json.dumps(replacement.peers()))
        plan=replacement.root/"restore.plan"
        info=archive.run("plan","--token",second["token"],selector,f"g0@{deleted}",
                         "--peers",peers,"--out",plan)
        assert info["resolved"]["positions"]["g0"]==deleted-int(present)
        archive.run("verify","--plan",plan)
        def install(i):
            archive.run("restore","--plan",plan,"--member",str(i+1),"--dir",replacement.directory(i))
        with ThreadPoolExecutor(3) as pool:
            list(pool.map(install,range(3)))
        try:
            replacement.start()
            doc=replacement.query("bank0","words.pending","document",1)
            assert (doc["input"]["text"] if doc else None)==("original" if present else None)
            assert replacement.query("bank1","words.pending","audit")["input"]["text"]=="legitimate"
            retry=replacement.transfer("payment",17)
            assert retry["value"]==[83,17] and retry["duplicate"]
            assert replacement.transfer("fresh",2)["value"]==[81,19]
            print(json.dumps({"selector":selector,"positions":info["resolved"]["positions"],
                             "present":present,"retry":retry["value"],"next":[81,19]}),flush=True)
        finally:
            replacement.stop()


@contextlib.contextmanager
def local_s3():
    """Signed S3 HTTP with complete URL prefixes and no external bucket."""
    import boto3
    from moto.server import ThreadedMotoServer

    service = ThreadedMotoServer(ip_address="127.0.0.1", port=0, verbose=False)
    service.start()
    try:
        host, port = service.get_host_and_port()
        endpoint = f"http://{host}:{port}"
        region, bucket = "us-east-1", "flower-test"
        access_key, secret_key = secrets.token_hex(16), secrets.token_hex(32)
        s3 = boto3.client("s3", endpoint_url=endpoint, region_name=region,
                          aws_access_key_id=access_key, aws_secret_access_key=secret_key)
        s3.create_bucket(Bucket=bucket)
        yield f"s3://{bucket}/distributed/prefix", {
            "FLOWER_BACKUP_S3_ENDPOINT": endpoint, "FLOWER_BACKUP_S3_REGION": region,
            "FLOWER_BACKUP_S3_ADDRESSING": "path", "FLOWER_BACKUP_S3_ACCESS_KEY_ID": access_key,
            "FLOWER_BACKUP_S3_SECRET_ACCESS_KEY": secret_key,
        }
        for directory in ["flower-recovery/v1/global", "flower-recovery/v1/base",
                          "groups/g0/flower-recovery/v1/base", "groups/g1/flower-recovery/v1/base"]:
            prefix = "distributed/prefix/" + directory + "/"
            reply = s3.list_objects_v2(Bucket=bucket, Prefix=prefix, MaxKeys=1)
            assert reply["KeyCount"] == 1, prefix
    finally:
        service.stop()


if __name__=="__main__":
    cli=argparse.ArgumentParser(description=__doc__)
    cli.add_argument("--server",required=True,type=Path)
    cli.add_argument("--guest",required=True,type=Path)
    storage=cli.add_mutually_exclusive_group()
    storage.add_argument("--backup-url", help="S3 archive URL for a dedicated test bucket")
    storage.add_argument("--local-s3", action="store_true", help="start a local Moto S3 service")
    args=cli.parse_args()
    with tempfile.TemporaryDirectory(prefix="flower-two-bases-") as tmp:
        backend = local_s3() if args.local_s3 else contextlib.nullcontext((args.backup_url, {}))
        with backend as (url, s3_env):
            run(args.server.resolve(),args.guest.resolve(),Path(tmp),url,s3_env)
