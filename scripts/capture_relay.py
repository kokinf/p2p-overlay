"""Capture one confirmed three-relay delivery on a private Docker test network."""
import argparse
import datetime as dt
import hashlib
import json
from pathlib import Path
import re
import struct
import subprocess
import sys
import time
import uuid

def call(*args):
    return subprocess.check_output(args, text=True, encoding="utf-8", errors="replace")

def check_capture(data, marker, relay_ip, neighbors, when):
    order = {bytes.fromhex("d4c3b2a1"): "<", bytes.fromhex("a1b2c3d4"): ">"}[data[:4]]
    if struct.unpack_from(order+"I", data, 20)[0] != 1:
        raise ValueError("Ethernet capture required")
    offset, count, peers = 24, 0, set()
    while offset < len(data):
        sec, us, size, _ = struct.unpack_from(order+"IIII", data, offset)
        offset += 16
        frame = data[offset:offset+size]
        offset += size
        if len(frame) != size:
            raise ValueError("truncated capture")
        if abs(sec + us/1e6 - when) > 2 or frame[12:14] != bytes.fromhex("0800") or frame[23] != 6:
            continue
        ips = [".".join(map(str, frame[i:i+4])) for i in (26,30)]
        if relay_ip in ips:
            count += 1
            peers.update(ips)
    if not set(neighbors).issubset(peers) or marker.encode() in data:
        raise ValueError("missing adjacent TCP traffic or plaintext exposed")
    return count

def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", type=Path)
    out = parser.parse_args().output.resolve()
    out.mkdir(parents=True, exist_ok=False)
    tag = uuid.uuid4().hex[:12]
    work = Path("run", "capture-"+tag).resolve()
    work.mkdir(parents=True)
    state = work/"state"
    image = "p2p-capture:"+tag
    call("go","build","-o",str(work/"node.exe"),"./cmd/node")
    ids = call(str(work/"node.exe"),"gen-identities","7",str(state)).splitlines()
    (work/"ids.txt").write_text("\n".join(ids))
    call("docker","build","-t",image,".")
    call(sys.executable,"scripts/generate_network_lab.py","--root",str(work),"--state-root",str(state),"--image",image)
    marker = "relay-check-"+tag
    config = work/"node-0.json"
    cfg=json.loads(config.read_bytes())
    cfg["experiment"].update(message=marker,repeats=1,delay="35s")
    config.write_text(json.dumps(cfg))
    compose = ["docker","compose","-p","capture-"+tag,"-f",str(work/"compose.json")]
    try:
        call(*compose,"up","-d")
        for i in (1,2,4,5,6):
            call(*compose,"exec","-d","node-"+str(i),"tcpdump","-i","eth0","-s","0","-U","-w","/tmp/control.pcap","tcp")
        deadline=time.monotonic()+120
        while time.monotonic()<deadline:
            logs=call(*compose,"logs","--no-color")
            if "operation=message success=true" in logs:
                break
            time.sleep(2)
        else:
            raise RuntimeError("no confirmed delivery")
        match=re.search(r"(\d{4}/\d\d/\d\d \d\d:\d\d:\d\d) \[APP\] (\w+) tunnel=(\w+) seq=(\d+): [^\n]*"+marker,logs)
        stamp,receiver,tid,seq=match.groups()
        hops=dict(re.findall(r"\[TUNNEL_HOP\] node=(\w+) tunnel="+tid+" seq="+seq+r" next=(\w+)",logs))
        if receiver!=ids[3] or len(hops)!=3:
            raise ValueError("invalid delivery trace")
        last=next(peer for peer in hops if hops[peer]==receiver)
        middle=next(peer for peer in hops if hops[peer]==last)
        first=next(peer for peer in hops if hops[peer]==middle)
        path=[ids[0],first,middle,last,receiver]
        if len(set(path))!=5:
            raise ValueError("repeated hop")
        service="node-"+str(ids.index(middle))
        call(*compose,"exec","-T",service,"pkill","-INT","tcpdump")
        call(*compose,"cp",service+":/tmp/control.pcap",str(out/"relay.pcap"))
        ip=lambda peer: "172.29.211."+str(10+ids.index(peer))
        when=dt.datetime.strptime(stamp,"%Y/%m/%d %H:%M:%S").replace(tzinfo=dt.timezone.utc).timestamp()
        data=(out/"relay.pcap").read_bytes()
        count=check_capture(data,marker,ip(middle),[ip(first),ip(last)],when)
        (out/"delivery.log").write_text("\n".join(line for line in logs.splitlines() if tid in line or "operation=message" in line),encoding="utf-8")
        evidence=dict(marker=marker,tunnel=tid,sequence=int(seq),path=path,capture_node=middle,packets_in_window=count,plaintext_present=False,delivery_utc=stamp,sha256=hashlib.sha256(data).hexdigest(),image=call("docker","image","inspect","--format","{{.Id}}",image).strip())
        (out/"verification.json").write_text(json.dumps(evidence,indent=2))
    finally:
        call(*compose,"down")

if __name__=="__main__":
    main()
