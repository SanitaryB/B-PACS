"""PACS command line and DICOM server."""

import argparse
import errno
import ipaddress
import logging
import socket
import sqlite3
import sys
from contextlib import ExitStack
from datetime import datetime
from pathlib import Path
from time import sleep

from pynetdicom import AE, _config, evt
from pynetdicom.sop_class import Verification

from .a_upload import store
from .c_query_retrieve import QUERY_MODELS, adjust_move_response, find, move
from .database import (
    archive_writer,
    audit,
    collect_unused,
    database,
    initialize,
    inspect_archive,
    registered_device,
)
from .log import AssociationLog, export_log, log_response, open_log
from .utils import STORAGE_CLASSES, TRANSFER_SYNTAXES

LOG = logging.getLogger("pacs")
CLEANUP_INTERVAL = 3600


def serve(root, address, port, title, *, verbose=False, dicom_log=False):
    ae = AE(ae_title=title)
    ae.maximum_associations = 32
    ae.maximum_pdu_size = 128 * 1024  # 128 KiB per incoming PDU.
    ae.require_called_aet = True
    ae.acse_timeout, ae.dimse_timeout, ae.network_timeout = 15, 60, 65
    _config.STORE_RECV_CHUNKED_DATASET = True
    for sop in STORAGE_CLASSES:
        ae.add_supported_context(sop, TRANSFER_SYNTAXES)
        ae.add_requested_context(sop, TRANSFER_SYNTAXES)
    for sop in (Verification, *QUERY_MODELS):
        ae.add_supported_context(sop, TRANSFER_SYNTAXES)

    def record_rejection(event, audit_id):
        with writer() as db:
            db.execute("UPDATE audit SET result='denied' WHERE id=?", (audit_id,))
        if verbose:
            rejection = event.assoc.acceptor.primitive
            hint = (
                "被叫 AE Title 不匹配"
                if (rejection.result_source, rejection.diagnostic) == (1, 7)
                else f"关联协商被拒绝（来源 {rejection.result_source}，诊断 {rejection.diagnostic}）"
            )
            print(f"拒绝连接 {event.assoc.requestor.ae_title}，{hint}", file=sys.stderr, flush=True)

    def authorize(event):
        peer = event.assoc.requestor
        name = peer.primitive.calling_ae_title
        try:
            with writer() as db:
                registered = registered_device(db, name, peer.address)
                audit_id = audit(
                    db, name, "ASSOCIATE", peer.address, "allowed" if registered else "denied"
                )
            if registered:
                event.assoc.bind(evt.EVT_REJECTED, record_rejection, [audit_id])
                return
        except Exception:
            # Exceptions in EVT_REQUESTED do not reject an association automatically.
            LOG.exception("Cannot authorize association")
            reason, hint = 1, "白名单暂不可用"
        else:
            reason, hint = 3, "设备未启用或 AE Title 与来源 IP 不匹配"

        event.assoc.acse.send_reject(1, 1, reason)
        if verbose:
            print(f"拒绝连接 {name}（{peer.address}），{hint}", file=sys.stderr, flush=True)
        event.assoc.dul.join(timeout=1)

    collect_unused(root)
    with archive_writer(root) as writer, ExitStack() as resources:
        handlers = [
            (evt.EVT_REQUESTED, authorize),
            (evt.EVT_C_STORE, store, [root, writer]),
            (evt.EVT_C_FIND, find, [root, title, writer]),
            (evt.EVT_C_MOVE, move, [root, writer]),
            # Log the corrected C-MOVE counts.
            (evt.EVT_DIMSE_SENT, adjust_move_response),
            (evt.EVT_DIMSE_SENT, log_response, [verbose, writer]),
        ]
        if dicom_log:
            stream = resources.enter_context(open_log(root))
            handlers.append((evt.EVT_REQUESTED, AssociationLog, [stream]))
        server = ae.start_server((address, port), block=False, evt_handlers=handlers)
        # On Linux, accepted sockets inherit TCP_NODELAY from the listener.
        server.socket.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        print(f"READY {title} {server.server_address[0]} {server.server_address[1]}", flush=True)
        try:
            while True:
                sleep(CLEANUP_INTERVAL)
                try:
                    collect_unused(root)
                except (OSError, sqlite3.Error):
                    LOG.exception("Archive file cleanup failed")
        except KeyboardInterrupt:
            pass
        finally:
            ae.shutdown()


def ae_title(value):
    valid, _ = _config.VALIDATORS["AE"](value)
    if not value or value.strip() != value or not valid:
        raise argparse.ArgumentTypeError("AE Title 须为 1–16 个可打印 ASCII 字符，不含反斜杠或首尾空格")
    return value


def port_number(value):
    try:
        port = int(value)
    except ValueError as error:
        raise argparse.ArgumentTypeError("端口须为 0–65535 之间的整数") from error
    if not 0 <= port <= 65535:
        raise argparse.ArgumentTypeError("端口须在 0–65535 之间")
    return port


def parse_args():
    common = argparse.ArgumentParser(add_help=False)
    common.add_argument(
        "--root", type=Path, default=argparse.SUPPRESS, help="归档目录（默认 pacs-data）"
    )
    cli = argparse.ArgumentParser(
        prog="pacs", parents=[common], description="B 端 PACS 归档服务器"
    )
    actions = cli.add_subparsers(dest="action", required=True)
    run = actions.add_parser("serve", parents=[common], help="启动 DICOM 服务")
    run.add_argument("--address", default="127.0.0.1", help="监听地址（默认 127.0.0.1）")
    run.add_argument(
        "--port", type=port_number, default=11112, help="监听端口（默认 11112，0 为自动分配）"
    )
    run.add_argument("--ae", type=ae_title, default="B_PACS", help="Called AE Title（默认 B_PACS）")
    run.add_argument("-v", "--verbose", action="store_true", help="在终端显示各请求的最终状态")
    run.add_argument(
        "--log", "--dicom-log", dest="dicom_log", action="store_true", help="记录通信详情，可能包含患者标识"
    )
    device = actions.add_parser(
        "device", parents=[common], help="管理设备白名单",
        description="用 pacs device list 查看白名单，用 pacs device AE IP 登记或更新设备。",
    )
    device.add_argument("ae", type=ae_title, metavar="AE|list", help="设备的 AE Title 或 list")
    device.add_argument("address", nargs="?", type=ipaddress.IPv4Address, help="设备的 IPv4 地址")
    device.add_argument("--port", type=port_number, help="回传端口，省略时沿用原值，设为 0 关闭回传")
    device.add_argument("--disable", action="store_true", help="停用设备，拒绝新连接和后续回传请求")
    actions.add_parser(
        "verify", parents=[common], help="核验数据库、外键及影像 SHA-256，有异常时返回非零退出码"
    )
    export = actions.add_parser("log", parents=[common], help="将通信日志导出为 CSV")
    export.add_argument("output", nargs="?", type=Path, help="CSV 文件名，默认按时间命名")
    args = cli.parse_args()
    if args.action == "device" and args.address is None:
        if args.ae != "list":
            device.error("登记或停用设备需要提供 IPv4 地址")
        if args.disable or args.port is not None:
            device.error("pacs device list 不接受 --disable 或 --port")
    return args


def entrypoint():
    args = parse_args()
    root = getattr(args, "root", Path("pacs-data")).resolve()
    try:
        if args.action == "log":
            output = args.output or Path(f"pacs-{datetime.now():%Y%m%d-%H%M%S-%f}.csv")
            count = export_log(root, output)
            print(f"已导出 {count} 条 DICOM 通信记录到 {output}")
            return 0

        register = args.action == "device" and args.address is not None and not args.disable
        initialize(root, create=args.action == "serve" or register)
        if args.action == "serve":
            serve(root, args.address, args.port, args.ae, verbose=args.verbose, dicom_log=args.dicom_log)
        elif args.action == "verify":
            return int(bool(inspect_archive(root)))
        elif args.address is None:
            with database(root) as db:
                rows = db.execute("SELECT ae,address,port,enabled FROM devices ORDER BY ae").fetchall()
                audit(db, "admin", "DEVICES", result=str(len(rows)))
            print("AE Title\tIPv4\t回传端口\t状态" if rows else "尚未登记设备")
            for row in rows:
                print(
                    f"{row['ae']}\t{row['address']}\t{row['port']}\t{'启用' if row['enabled'] else '停用'}"
                )
        else:
            with database(root) as db:
                if args.disable:
                    row = db.execute(
                        """UPDATE devices SET address=?,port=COALESCE(?,port),enabled=0
                        WHERE ae=? RETURNING port""",
                        (str(args.address), args.port, args.ae),
                    ).fetchone()
                    if row is None:
                        sys.exit(f"未登记设备 {args.ae}，可用 pacs device list 查看白名单")
                else:
                    row = db.execute(
                        """INSERT INTO devices(ae,address,port,enabled) VALUES(?,?,COALESCE(?,0),1)
                    ON CONFLICT(ae) DO UPDATE SET address=excluded.address,
                    port=COALESCE(?,devices.port), enabled=1 RETURNING port""",
                        (args.ae, str(args.address), args.port, args.port),
                    ).fetchone()
                result = f"{args.address}:{row['port']} {'disabled' if args.disable else 'enabled'}"
                audit(db, "admin", "DEVICE", args.ae, result)
            port = row["port"] or "未设置（不接收回传）"
            print(
                f"已{'停用' if args.disable else '启用'}设备 {args.ae}，地址 {args.address}，回传端口 {port}"
            )
    except (OSError, sqlite3.Error, ValueError, RuntimeError) as error:
        if args.action == "serve" and isinstance(error, OSError):
            if error.errno == errno.EADDRINUSE:
                sys.exit(f"{args.address}:{args.port} 已被占用，可用 --port 指定其他端口")
            if error.errno == errno.EADDRNOTAVAIL:
                sys.exit(f"{args.address} 不是本机地址，请检查 --address")
        sys.exit(f"PACS 操作失败：{error}")
    return 0
