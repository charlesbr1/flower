#!/usr/bin/env python3
"""Select both sides of a deletion from a later full base, without a manual tick."""
import argparse
from concurrent.futures import ThreadPoolExecutor
import json
from pathlib import Path
import shutil
import tempfile

from drill import Archive
from exercise import Members


def run(binary, guest, root):
    source = Members(binary,root/"source",3)
    archive = Archive(binary,root,source.env)
    source.options += ["--multi-group-recovery","--backup-dir",str(archive.objects),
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
    for selector, present in [("--before",True),("--through",False)]:
        replacement=Members(binary,root/selector[2:],3,restored=True)
        peers=replacement.root/"peers.json"
        peers.write_text(json.dumps(replacement.peers()))
        plan=replacement.root/"restore.plan"
        info=archive.run("plan","--token",second["token"],selector,f"g0@{deleted}",
                         "--peers",peers,"--out",plan)
        assert info["resolved"]["positions"]["g0"]==deleted-int(present)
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


if __name__=="__main__":
    cli=argparse.ArgumentParser(description=__doc__)
    cli.add_argument("--server",required=True,type=Path)
    cli.add_argument("--guest",required=True,type=Path)
    args=cli.parse_args()
    with tempfile.TemporaryDirectory(prefix="flower-two-bases-") as tmp:
        run(args.server.resolve(),args.guest.resolve(),Path(tmp))
