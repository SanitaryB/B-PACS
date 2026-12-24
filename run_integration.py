"""Validate A/C endpoints, register them with B, and start the existing PACS CLI."""

import argparse
import ipaddress
import json
import os
import subprocess
import sys
from pathlib import Path

from pacs.server import ae_title


def port(value, field):
    if type(value) is not int or not 1 <= value <= 65535:
        raise ValueError(f"{field} 须填写 1–65535 的整数")
    return value


def ipv4(value, field):
    try:
        if not isinstance(value, str):
            raise ValueError
        address = ipaddress.IPv4Address(value)
        if address.is_unspecified or address.is_multicast or address == ipaddress.IPv4Address("255.255.255.255"):
            raise ValueError
    except ValueError as exc:
        raise ValueError(f"{field} 须填写具体的 IPv4 地址，联调时使用双方可达的网卡地址") from exc
    return str(address)


def title(value, field):
    try:
        if not isinstance(value, str) or "<" in value or ">" in value:
            raise ValueError
        return ae_title(value)
    except (ValueError, argparse.ArgumentTypeError) as exc:
        raise ValueError(f"{field} 须填写实际 AE Title，使用 1–16 个可打印 ASCII 字符") from exc


def read_config(path):
    config = json.loads(path.read_text(encoding="utf-8"))
    b = config["b"]
    bind = ipv4(b["ip"], "b.ip")
    listen_port = port(b["port"], "b.port")
    called_ae = title(b["ae"], "b.ae")
    archive = b["archive"]
    if not isinstance(archive, str) or not archive.strip() or "<" in archive or ">" in archive:
        raise ValueError("b.archive 须填写一个归档目录")
    root = (path.parent / archive).resolve()

    registrations, seen = [], {called_ae, "list"}
    for label in ("a", "c"):
        if not isinstance(config[label], list) or not config[label]:
            raise ValueError(f"{label} 须至少填写一个设备")
        for i, device in enumerate(config[label], 1):
            field = f"{label}[{i}]"
            name = title(device["ae"], f"{field}.ae")
            address = ipv4(device["ip"], f"{field}.ip")
            if name in seen:
                raise ValueError(f"{field}.ae 重复或为保留名，各端需要独立 AE Title")
            seen.add(name)
            return_port = port(device["receive_port"], f"{field}.receive_port") if label == "c" else 0
            registrations.append((name, address, return_port))
    return root, bind, listen_port, called_ae, registrations


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("config", type=Path)
    parser.add_argument("--check", action="store_true", help="校验并显示配置，不登记设备或启动服务")
    parser.add_argument("--dicom-log", action="store_true", help="保留详细通信记录，供合成或合规脱敏样本联调")
    args = parser.parse_args()
    try:
        root, bind, listen_port, called_ae, devices = read_config(args.config.resolve())
    except (OSError, ValueError, KeyError, TypeError) as exc:
        parser.exit(2, f"配置未就绪：{exc}\n")
    print(f"B {called_ae} {bind}:{listen_port}，归档 {root}", flush=True)
    for name, address, return_port in devices:
        print(f"{'C' if return_port else 'A'} {name} {address}，回传端口 {return_port or '无'}", flush=True)
    if args.check:
        return 0

    cli = [sys.executable, "-m", "pacs", "--root", str(root)]
    for name, address, return_port in devices:
        result = subprocess.run([*cli, "device", name, address, "--port", str(return_port)])
        if result.returncode:
            return result.returncode
    command = [*cli, "serve", "--address", bind, "--port", str(listen_port), "--ae", called_ae, "--verbose"]
    if args.dicom_log:
        command.append("--log")
    os.execv(sys.executable, command)


if __name__ == "__main__":
    raise SystemExit(main())
