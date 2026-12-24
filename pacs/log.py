"""DICOM communication logs and CSV export."""

import csv
import json
import logging
import os
import sys
from datetime import UTC, datetime
from functools import lru_cache
from io import BytesIO
from tempfile import NamedTemporaryFile
from time import monotonic

from pynetdicom import evt
from pynetdicom.dsutils import decode
from pynetdicom.status import (
    QR_FIND_SERVICE_CLASS_STATUS,
    QR_MOVE_SERVICE_CLASS_STATUS,
    STORAGE_SERVICE_CLASS_STATUS,
    VERIFICATION_SERVICE_CLASS_STATUS,
    code_to_category,
)

from .database import log_event

LOG = logging.getLogger("pacs")
LOG_NAME = "dicom.jsonl"
OPERATIONS = {0x0001: "C-STORE", 0x0020: "C-FIND", 0x0021: "C-MOVE", 0x0030: "C-ECHO"}
SERVICES = {
    "C-STORE": ("上传", "Instance stored", STORAGE_SERVICE_CLASS_STATUS),
    "C-FIND": ("查询", "Matching complete", QR_FIND_SERVICE_CLASS_STATUS),
    "C-MOVE": ("调阅", "Sub-operations complete without failures or warnings", QR_MOVE_SERVICE_CLASS_STATUS),
    "C-ECHO": ("连接验证", "Verification successful", VERIFICATION_SERVICE_CLASS_STATUS),
}

MOVE_COUNTS = (
    ("NumberOfCompletedSuboperations", "completed", "成功"),
    ("NumberOfFailedSuboperations", "failed", "失败"),
    ("NumberOfWarningSuboperations", "warnings", "警告"),
    ("NumberOfRemainingSuboperations", "remaining", "剩余"),
)
FIELDS = (
    "time_utc", "calling_ae", "called_ae", "operation", "summary", "duration_ms", "status", "error",
    "matches", *(field for _, field, _ in MOVE_COUNTS), "direction", "peer_ip", "peer_port",
    "association_id", "request_seq", "message_id", "parent_association_id", "parent_request_seq",
    "parent_message_id", "destination", "instance_uid", "failed_uids",
    "status_category", "status_description", "sop_class_uid", "transfer_syntax_uid",
    "query", "contexts",
)
QUERY_LABELS = {"PATIENT": "患者", "STUDY": "检查", "SERIES": "序列", "IMAGE": "实例"}


def open_log(root):
    fd = os.open(root / LOG_NAME, os.O_CREAT | os.O_APPEND | os.O_RDWR, 0o600)
    try:
        # A previous write may have stopped mid-record.
        size = os.fstat(fd).st_size
        if size and os.pread(fd, 1, size - 1) != b"\n":
            os.write(fd, b"\n")
        return os.fdopen(fd, "ab", buffering=0)
    except OSError:
        os.close(fd)
        raise


class AssociationLog:
    """A peer can reuse a message ID after the final response."""

    def __init__(self, event, stream, parent=None):
        assoc = event.assoc
        assoc.communication_log = self
        self.stream = stream
        self.pending = {}
        self.request_seq = 0
        self.contexts = {}
        self.started = monotonic()
        peer = assoc.acceptor if assoc.is_requestor else assoc.requestor
        request = assoc.requestor.primitive
        self.info = {
            "association_id": os.urandom(8).hex(),
            "direction": "outbound" if assoc.is_requestor else "inbound",
            "calling_ae": request.calling_ae_title,
            "called_ae": request.called_ae_title,
            "peer_ip": peer.address,
            "peer_port": peer.port,
        }
        if parent:
            self.info.update(parent)
        # Manual whitelist rejection in EVT_REQUESTED bypasses EVT_REJECTED.
        if assoc.is_rejected:
            self.negotiated(event)
            return
        assoc.bind(evt.EVT_ACCEPTED, self.negotiated)
        assoc.bind(evt.EVT_REJECTED, self.negotiated)
        assoc.bind(evt.EVT_ABORTED, self.aborted)
        assoc.bind(evt.EVT_DIMSE_SENT if assoc.is_requestor else evt.EVT_DIMSE_RECV, self.request)
        if assoc.is_requestor:
            assoc.bind(evt.EVT_DIMSE_RECV, self.response)

    def write(self, operation, status, started, **fields):
        if fields.get("status_category") == "Pending":
            fields.pop("query", None)  # Only the final response needs the full identifier.
        row = {
            **self.info,
            "time_utc": datetime.now(UTC).isoformat(timespec="milliseconds"),
            "operation": operation,
            "status": status,
            "duration_ms": round((monotonic() - started) * 1000, 3),
            **fields,
        }
        try:
            self.stream.write((json.dumps(row, ensure_ascii=False, separators=(",", ":")) + "\n").encode())
        except OSError:
            LOG.exception("Cannot write DICOM communication log")

    def negotiated(self, event):
        assoc = event.assoc
        results = {cx.context_id: cx for cx in assoc.accepted_contexts + assoc.rejected_contexts}
        contexts = []
        for proposal in assoc.requestor.requested_contexts:
            chosen = results.get(proposal.context_id)
            accepted = chosen.transfer_syntax[0] if chosen and chosen.result == 0 else None
            if accepted:
                self.contexts[proposal.context_id] = (proposal.abstract_syntax, accepted)
            contexts.append({
                "context_id": proposal.context_id,
                "sop_class_uid": proposal.abstract_syntax,
                "proposed": proposal.transfer_syntax,
                "result": chosen.status if chosen else "Not negotiated",
                "accepted": accepted,
            })
        if assoc.is_rejected:
            reason = assoc.acceptor.primitive.reason_str
            self.write("ASSOCIATE", "rejected", self.started, contexts=contexts, error=reason)
        else:
            self.write("ASSOCIATE", "accepted", self.started, contexts=contexts)

    def request(self, event):
        cmd = event.message.command_set
        operation = OPERATIONS.get(cmd.CommandField)
        if not operation:
            return
        self.request_seq += 1
        sop, syntax = self.contexts[event.message.context_id]
        fields = {
            "operation": operation,
            "request_seq": self.request_seq,
            "message_id": cmd.MessageID,
            "sop_class_uid": sop,
            "transfer_syntax_uid": syntax,
        }
        if operation == "C-STORE":
            fields["instance_uid"] = cmd.AffectedSOPInstanceUID
        elif operation == "C-FIND":
            fields["matches"] = 0
        elif operation == "C-MOVE":
            fields["destination"] = cmd.MoveDestination
        self.pending[cmd.MessageID] = (monotonic(), fields)

    def response(self, event):
        cmd = event.message.command_set
        message_id = cmd.get("MessageIDBeingRespondedTo")
        if message_id not in self.pending:
            return
        started, fields = self.pending[message_id]
        operation = fields["operation"]
        category, description = describe_status(operation, cmd.Status)
        if category == "Pending":
            if operation == "C-FIND":
                fields["matches"] += 1
        else:
            self.pending.pop(message_id)
        if category in ("Failure", "Warning", "Unknown"):
            fields["error"] = cmd.get("ErrorComment") or description
        if operation == "C-MOVE":
            # Do not carry the remaining count over to the final response.
            fields = fields | _move_counts(cmd)
            if fields.get("failed") and category != "Pending" and event.message.data_set:
                # Read the actual failure list without moving the outgoing stream's cursor.
                syntax = fields["transfer_syntax_uid"]
                data = BytesIO(event.message.data_set.getvalue())
                failed = decode(data, syntax.is_implicit_VR, syntax.is_little_endian)
                uids = failed.get("FailedSOPInstanceUIDList")
                if uids:
                    fields["failed_uids"] = [uids] if isinstance(uids, str) else list(uids)
        self.write(
            status=f"0x{cmd.Status:04X}", started=started,
            status_category=category, status_description=description, **fields,
        )

    def aborted(self, event):
        self.write("ABORT", "aborted", self.started)
        while self.pending:
            _, (started, fields) = self.pending.popitem()
            self.write(status="interrupted", started=started, **fields)


def record_identifier(event, identifier):
    trace = getattr(event.assoc, "communication_log", None)
    if trace and event.request.MessageID in trace.pending:
        _, fields = trace.pending[event.request.MessageID]
        fields["query"] = {
            element.keyword or str(element.tag): str(element.value) if not element.is_empty else ""
            for element in identifier if element.VR not in ("OB", "OW", "UN", "SQ")
        }


def log_response(event, verbose, writer):
    cmd = event.message.command_set
    if "Status" not in cmd:
        return
    trace = getattr(event.assoc, "communication_log", None)
    if trace:
        trace.response(event)
    if cmd.Status in (0xFF00, 0xFF01):
        return
    if verbose:
        service = OPERATIONS[cmd.CommandField & 0x7FFF]
        target = cmd.get("AffectedSOPInstanceUID") or f"请求 {cmd.MessageIDBeingRespondedTo}"
        matches, unsupported = getattr(event.assoc, "find_result", (None, False))
        print(
            event.assoc.requestor.ae_title,
            target,
            status_text(service, cmd, matches=matches, unsupported=unsupported),
            file=sys.stderr,
            flush=True,
        )
    if cmd.CommandField == 0x8001 and cmd.Status == 0:
        return  # The archive transaction already recorded a successful store.
    log_event(
        writer(),
        event.assoc.requestor.ae_title,
        "DIMSE_RSP",
        f"{cmd.CommandField:04X}/{cmd.MessageIDBeingRespondedTo}",
        f"{cmd.Status:04X}",
        best_effort=True,
    )


def export_log(root, destination):
    """Export complete records up to the file size at open time."""
    source = root / LOG_NAME
    if not source.is_file():
        raise FileNotFoundError("No DICOM log found. Start the server with --log first.")
    count = 0
    warned_queries = set()
    with source.open("rb") as log, NamedTemporaryFile(
        mode="w", encoding="utf-8-sig", newline="", dir=destination.parent
    ) as output:
        remaining = os.fstat(log.fileno()).st_size
        writer = csv.DictWriter(output, FIELDS, extrasaction="ignore")
        writer.writeheader()
        while remaining:
            line = log.readline(remaining)
            if not line.endswith(b"\n"):
                break
            remaining -= len(line)
            try:
                row = _export_row(line, warned_queries)
            except (ValueError, KeyError, TypeError, AttributeError):
                LOG.warning("Skipped invalid DICOM log record at byte %d", log.tell() - len(line))
                continue
            writer.writerow(row)
            count += 1
        output.flush()
        os.link(output.name, destination)
    return count


def _export_row(line, warned_queries):
    row = json.loads(line)
    if not isinstance(row, dict) or not isinstance(row.get("operation"), str):
        raise ValueError("Missing operation")
    status = row["status"]
    if status not in ("accepted", "rejected", "aborted", "interrupted"):
        if not isinstance(status, str) or not status.startswith("0x") or len(status) != 6:
            raise ValueError("Invalid status")
        if "status_category" not in row:
            row["status_category"], row["status_description"] = describe_status(
                row["operation"], int(status, 16)
            )
    # Preserve FF01 when filtering the CSV down to final responses.
    unsupported = False
    if row["operation"] == "C-FIND" and "association_id" in row and "message_id" in row:
        key = (row["association_id"], row.get("request_seq"), row["message_id"])
        if row["status"] == "0xFF01":
            warned_queries.add(key)
        elif row["status"] != "0xFF00":
            unsupported = key in warned_queries
            warned_queries.discard(key)
    row["summary"] = _summary(row, unsupported=unsupported)
    for key in ("query", "contexts", "failed_uids"):
        if key in row:
            row[key] = json.dumps(row[key], ensure_ascii=False)
    # Spreadsheets can interpret remote AE titles and error comments as formulas.
    for key in ("calling_ae", "called_ae", "destination", "error"):
        if row.get(key, "").lstrip().startswith(("=", "+", "-", "@")):
            row[key] = "'" + row[key]
    return row


@lru_cache(maxsize=128)
def describe_status(operation, code):
    """Status codes are specific to each DICOM service."""
    if operation not in SERVICES:
        return code_to_category(code), "Unknown operation"
    _, success, codes = SERVICES[operation]
    category, description = codes.get(code, ("Unknown", "Unrecognized status"))
    if code == 0:
        description = success
    elif code == 0xFF01 and operation == "C-FIND":
        description = "Match returned with unsupported optional query keys"
    elif code == 0xB000 and operation == "C-MOVE":
        description = "Sub-operations complete with warnings or partial failures"
    return category, description or category


def _move_counts(fields):
    return {field: fields.get(key) for key, field, _ in MOVE_COUNTS if key in fields}


def _summary(row, *, unsupported=False):
    status = row["status"]
    if status == "accepted":
        contexts = row.get("contexts", [])
        if not contexts:
            return "连接已建立"
        accepted = sum(bool(context.get("accepted")) for context in contexts)
        return f"连接已建立，表示上下文协商通过 {accepted}/{len(contexts)} 项"
    if status == "rejected":
        return "连接被拒绝"
    if status == "aborted":
        return "连接中止"
    if status == "interrupted":
        return "通信中断，结果待确认"

    operation = row["operation"]
    label = SERVICES[operation][0] if operation in SERVICES else operation
    if operation == "C-STORE" and row.get("direction") == "outbound":
        label = "回传"
    if operation == "C-FIND":
        level = row.get("query", {}).get("QueryRetrieveLevel")
        label = QUERY_LABELS.get(level, "") + label
    if status is None:
        return f"{label}结果未知，未收到有效回执"

    code = int(status, 16) if isinstance(status, str) else status
    category = row["status_category"]
    matches = row.get("matches")
    if category == "Success":
        if operation == "C-FIND" and matches == 0:
            message = label + "完成，未找到匹配记录"
        elif operation == "C-FIND" and matches:
            message = f"{label}完成，共 {matches} 条匹配记录"
            if unsupported:
                message += "，部分可选查询键不受支持"
        elif operation == "C-MOVE" and "completed" in row:
            if row["completed"] == 0:
                return "调阅完成，没有可回传的实例"
            return f"调阅成功，已回传 {row['completed']} 个实例"
        else:
            message = label + "成功"
    elif category == "Pending":
        message = label + "进行中"
        if operation == "C-FIND" and matches is not None:
            message += f"，已返回 {matches} 条"
        if code == 0xFF01:
            message += "，部分可选查询键不受支持"
    elif category == "Cancel":
        message = label + "已取消"
    elif category == "Warning":
        message = (
            "调阅完成，有警告或部分失败"
            if operation == "C-MOVE"
            else label + "完成，有警告"
        )
    elif category == "Failure":
        if operation == "C-MOVE" and code == 0xA801:
            message = "调阅失败，回传目标未登记或未获授权"
        elif operation == "C-MOVE" and code == 0xA702:
            message = "调阅失败，请检查接收服务和归档完整性告警"
        elif code >> 8 == 0xA7:
            message = label + "失败，服务器资源暂不可用"
        elif code >> 8 == 0xA9:
            message = label + "失败，DICOM 数据或请求字段不符合要求"
        else:
            message = label + "失败，服务器无法处理请求"
    else:
        message = label + "返回了未识别的状态码"
    if operation == "C-MOVE" and any(row.get(field) for _, field, _ in MOVE_COUNTS):
        for _, field, name in MOVE_COUNTS:
            if field in row:
                message += f"，{name} {row[field]}"
    return message


def status_text(operation, status, *, matches=None, unsupported=False):
    """Format a pynetdicom response with its code and any peer-supplied detail."""
    fields = {} if status is None or isinstance(status, int) else status
    code = status if isinstance(status, int) else fields.get("Status")
    row = {"operation": operation, "status": code, "matches": matches}
    if code is None:
        return _summary(row)
    row["status_category"], _ = describe_status(operation, code)
    if operation == "C-MOVE":
        row.update(_move_counts(fields))
    text = f"{_summary(row, unsupported=unsupported)}（0x{code:04X}）"
    if fields.get("ErrorComment"):
        text += "，" + str(fields.get("ErrorComment"))
    return text
