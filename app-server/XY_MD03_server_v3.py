import socket
import json
import struct
import threading
import queue
from collections import defaultdict, deque
from datetime import datetime

from flask import Flask, request, jsonify
from flask_cors import CORS
from tinydb import TinyDB


# -------------------------- Global Configuration --------------------------
UDP_BUFFER_SIZE = 2048

HTTP_HOST = "0.0.0.0"
HTTP_PORT = 35088

SENSORS = [
    {
        "name": "com3",
        "udp_listen_port": 8884,
        "target_ip": "172.28.60.101",
        "target_port": 6664,
        "capture_queue_size": 247,
        "db_path": "modbus_db_xy_com4_sensor2.json",
    },
    {
        "name": "com4",
        "udp_listen_port": 8884,
        "target_ip": "172.28.60.101",
        "target_port": 6664,
        "capture_queue_size": 247,
        "db_path": "modbus_db_xy_com4_sensor1.json",
    },
]

SENSOR_MAP = {s["name"]: s for s in SENSORS}
CAPTURE_QUEUES = {s["name"]: queue.Queue(maxsize=s.get("capture_queue_size", 247)) for s in SENSORS}

SENSOR_DBS = {}
SENSOR_TABLES = {}
for s in SENSORS:
    db = TinyDB(s["db_path"])
    SENSOR_DBS[s["name"]] = db
    SENSOR_TABLES[s["name"]] = db.table("modbus_records")


# -------------------------- Minimal Register Decode Table --------------------------
INPUT_REGISTERS = {
    0x0001: {"name": "temperature_c", "scale": 0.1, "signed": True, "unit": "C"},
    0x0002: {"name": "humidity_percent", "scale": 0.1, "signed": False, "unit": "%"},
}

HOLD_REGISTERS = {
    0x0101: {"name": "device_address", "scale": 1, "signed": False, "unit": ""},
    0x0102: {"name": "baud_rate", "scale": 1, "signed": False, "unit": "bps"},
    0x0103: {"name": "temp_correction", "scale": 0.1, "signed": True, "unit": "C"},
    0x0104: {"name": "humi_correction", "scale": 0.1, "signed": True, "unit": "%"},
}


# -------------------------- CRC16 (Modbus RTU) --------------------------
def modbus_crc16(data: bytes) -> int:
    crc = 0xFFFF
    for byte in data:
        crc ^= byte
        for _ in range(8):
            if (crc & 1) != 0:
                crc >>= 1
                crc ^= 0xA001
            else:
                crc >>= 1
    return crc & 0xFFFF


def crc_bytes(data: bytes) -> bytes:
    return struct.pack("<H", modbus_crc16(data))


# -------------------------- Helpers --------------------------
def parse_int_field(value, field_name: str) -> int:
    if isinstance(value, bool):
        raise ValueError(f"{field_name} must be an integer")
    if isinstance(value, int):
        return value
    if isinstance(value, str):
        return int(value.strip(), 0)
    raise ValueError(f"{field_name} must be an integer or hex string")


def clean_hex_string(hex_str: str) -> str:
    return hex_str.replace(" ", "").replace("\n", "").replace("\t", "").strip()


def to_signed16(u16: int) -> int:
    return u16 - 0x10000 if (u16 & 0x8000) else u16


def drop_none(obj):
    if isinstance(obj, dict):
        out = {}
        for k, v in obj.items():
            if v is None:
                continue
            out[k] = drop_none(v)
        return out
    if isinstance(obj, list):
        return [drop_none(x) for x in obj]
    return obj


def decode_registers(function_code: int, start_addr: int, regs_u16: list):
    regmap = INPUT_REGISTERS if function_code == 0x04 else HOLD_REGISTERS
    decoded = []
    for i, raw in enumerate(regs_u16):
        addr = (start_addr + i) & 0xFFFF
        info = regmap.get(addr)
        if not info:
            decoded.append({
                "address": addr,
                "address_hex": f"0x{addr:04X}",
                "raw": raw,
                "known": False,
            })
            continue

        signed_val = to_signed16(raw) if info["signed"] else raw
        value = signed_val * info["scale"]
        decoded.append({
            "address": addr,
            "address_hex": f"0x{addr:04X}",
            "name": info["name"],
            "raw": raw,
            "signed_value": signed_val,
            "value": round(value, 6),
            "unit": info["unit"],
            "known": True,
        })
    return decoded


# -------------------------- Pending Request Matching --------------------------
class PendingRequest:
    def __init__(self, context: dict, timeout_s: float = 10.0):
        self.context = context
        self.timeout_s = timeout_s
        self._q = queue.Queue(maxsize=1)

    def fulfill(self, response: dict):
        try:
            self._q.put_nowait(response)
        except queue.Full:
            pass

    def wait(self):
        return self._q.get(timeout=self.timeout_s)


PENDING_LOCK = threading.Lock()
PENDING = defaultdict(deque)  # key=(sensor, slave_id, function_code) -> deque[PendingRequest]


def _pending_key(sensor: str, slave_id: int, function_code: int) -> tuple:
    return (sensor, slave_id, function_code)


def add_pending(req: PendingRequest):
    key = _pending_key(req.context["sensor"], req.context["slave_id"], req.context["function_code"])
    with PENDING_LOCK:
        PENDING[key].append(req)


def _deque_pop_index(dq: deque, idx: int):
    tmp = deque()
    item = None
    for i in range(len(dq)):
        x = dq.popleft()
        if i == idx:
            item = x
        else:
            tmp.append(x)
    dq.extend(tmp)
    return item


def match_pending(sensor: str, slave: int, fc: int, fields: dict):
    key = _pending_key(sensor, slave, fc)
    with PENDING_LOCK:
        dq = PENDING.get(key)
        if not dq:
            return None

        if fc in (3, 4):
            return dq.popleft()

        if fc == 6:
            reg_addr = fields.get("register_address")
            if reg_addr is None:
                return dq.popleft()
            for idx, req in enumerate(dq):
                if req.context.get("register_addr") == reg_addr:
                    return _deque_pop_index(dq, idx)
            return dq.popleft()

        if fc == 16:
            start_addr = fields.get("start_register_address")
            reg_count = fields.get("register_count")
            if start_addr is None or reg_count is None:
                return dq.popleft()
            for idx, req in enumerate(dq):
                if req.context.get("start_addr") == start_addr and req.context.get("reg_count") == reg_count:
                    return _deque_pop_index(dq, idx)
            return dq.popleft()

        return dq.popleft()


# -------------------------- Modbus Frame Build --------------------------
def build_modbus_request(payload: dict) -> dict:
    result = {"success": False, "error": "", "modbus_hex": "", "context": {}}

    try:
        slave_id = parse_int_field(payload.get("slave_id", 1), "slave_id")
        function_code = parse_int_field(payload.get("function_code"), "function_code")

        if not (1 <= slave_id <= 247):
            raise ValueError(f"slave_id must be 1-247 (got {slave_id})")

        if function_code in (3, 4):
            start_addr = parse_int_field(payload.get("start_addr"), "start_addr")
            reg_count = parse_int_field(payload.get("reg_count"), "reg_count")
            if not (0 <= start_addr <= 0xFFFF):
                raise ValueError(f"start_addr out of range (got {start_addr})")
            if not (1 <= reg_count <= 125):
                raise ValueError(f"reg_count must be 1-125 (got {reg_count})")

            pdu = struct.pack("!BBHH", slave_id, function_code, start_addr, reg_count)
            frame = pdu + crc_bytes(pdu)
            result["context"] = {
                "slave_id": slave_id,
                "function_code": function_code,
                "start_addr": start_addr,
                "reg_count": reg_count,
            }

        elif function_code == 6:
            register_addr = parse_int_field(payload.get("register_addr"), "register_addr")
            value_raw = parse_int_field(payload.get("value"), "value") & 0xFFFF
            pdu = struct.pack("!BBHH", slave_id, function_code, register_addr, value_raw)
            frame = pdu + crc_bytes(pdu)
            result["context"] = {
                "slave_id": slave_id,
                "function_code": function_code,
                "register_addr": register_addr,
                "value": value_raw,
            }

        elif function_code == 16:
            start_addr = parse_int_field(payload.get("start_addr"), "start_addr")
            values = payload.get("values")
            if not isinstance(values, list) or len(values) == 0:
                raise ValueError("values must be a non-empty list for function_code 16")

            values_u16 = [parse_int_field(v, "values") & 0xFFFF for v in values]
            reg_count = parse_int_field(payload.get("reg_count", len(values_u16)), "reg_count")
            if reg_count != len(values_u16):
                raise ValueError("reg_count must match len(values)")
            if not (1 <= reg_count <= 123):
                raise ValueError(f"reg_count must be 1-123 (got {reg_count})")

            byte_count = reg_count * 2
            pdu = struct.pack("!BBHHB", slave_id, function_code, start_addr, reg_count, byte_count)
            for v in values_u16:
                pdu += struct.pack("!H", v)
            frame = pdu + crc_bytes(pdu)
            result["context"] = {
                "slave_id": slave_id,
                "function_code": function_code,
                "start_addr": start_addr,
                "reg_count": reg_count,
                "values": values_u16,
            }

        else:
            raise ValueError(f"Unsupported function_code: {function_code} (support 3/4/6/16)")

        result["success"] = True
        result["modbus_hex"] = frame.hex().upper()
        return result

    except Exception as exc:
        result["error"] = str(exc)
        return result


# -------------------------- Modbus Frame Parse --------------------------
def parse_modbus_frame(data: bytes, sender_addr: tuple) -> dict:
    ts = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    res = {
        "status": "success",
        "error": "",
        "sender_info": {"ip": sender_addr[0], "port": sender_addr[1]},
        "raw_hex": data.hex().upper(),
        "timestamp": ts,
        "modbus": {
            "slave_address": None,
            "function_code": None,
            "message_type": "",
            "fields": {},
            "crc": {"received": None, "calculated": None, "check": False},
        },
    }

    if len(data) < 4:
        res["status"] = "failed"
        res["error"] = "Invalid Modbus data: insufficient length"
        return res

    slave = data[0]
    fc = data[1]
    res["modbus"]["slave_address"] = slave
    res["modbus"]["function_code"] = fc

    recv_crc = struct.unpack("<H", data[-2:])[0]
    calc_crc = modbus_crc16(data[:-2])
    res["modbus"]["crc"]["received"] = hex(recv_crc)
    res["modbus"]["crc"]["calculated"] = hex(calc_crc)
    res["modbus"]["crc"]["check"] = (recv_crc == calc_crc)
    if recv_crc != calc_crc:
        res["status"] = "failed"
        res["error"] = "CRC check failed"

    if fc & 0x80:
        orig_fc = fc & 0x7F
        exc_code = data[2] if len(data) >= 5 else None
        res["modbus"]["message_type"] = "exception_response"
        res["modbus"]["fields"] = {
            "original_function_code": orig_fc,
            "exception_code": exc_code,
        }
        return res

    if fc in (0x03, 0x04):
        if len(data) == 8:
            res["modbus"]["message_type"] = "request"
            start_addr = struct.unpack("!H", data[2:4])[0]
            reg_count = struct.unpack("!H", data[4:6])[0]
            res["modbus"]["fields"] = {
                "start_register_address": start_addr,
                "register_count": reg_count,
            }
            return res

        res["modbus"]["message_type"] = "response"
        byte_count = data[2]
        expected_len = byte_count + 5
        if len(data) != expected_len and not res["error"]:
            res["status"] = "failed"
            res["error"] = "Invalid response length"

        reg_count = byte_count // 2
        regs = []
        for i in range(reg_count):
            s = 3 + 2 * i
            e = s + 2
            if e > len(data) - 2:
                break
            regs.append(struct.unpack("!H", data[s:e])[0])

        res["modbus"]["fields"] = {
            "byte_count": byte_count,
            "register_count": reg_count,
            "register_data_u16": regs,
        }
        return res

    if fc == 0x06:
        res["modbus"]["message_type"] = "request_or_response"
        if len(data) != 8 and not res["error"]:
            res["status"] = "failed"
            res["error"] = "Invalid function 0x06 frame length"
        reg_addr = struct.unpack("!H", data[2:4])[0]
        value = struct.unpack("!H", data[4:6])[0]
        res["modbus"]["fields"] = {"register_address": reg_addr, "value": value}
        return res

    if fc == 0x10:
        if len(data) == 8:
            res["modbus"]["message_type"] = "response"
            start_addr = struct.unpack("!H", data[2:4])[0]
            reg_count = struct.unpack("!H", data[4:6])[0]
            res["modbus"]["fields"] = {"start_register_address": start_addr, "register_count": reg_count}
            return res

        res["modbus"]["message_type"] = "request"
        if len(data) < 9 and not res["error"]:
            res["status"] = "failed"
            res["error"] = "Invalid function 0x10 request length"
            return res

        start_addr = struct.unpack("!H", data[2:4])[0]
        reg_count = struct.unpack("!H", data[4:6])[0]
        byte_count = data[6]
        vals = []
        for i in range(reg_count):
            s = 7 + 2 * i
            e = s + 2
            if e > len(data) - 2:
                break
            vals.append(struct.unpack("!H", data[s:e])[0])

        res["modbus"]["fields"] = {
            "start_register_address": start_addr,
            "register_count": reg_count,
            "byte_count": byte_count,
            "values_u16": vals,
        }
        return res

    res["status"] = "failed"
    res["error"] = f"Unsupported function code 0x{fc:02X}"
    return res


# -------------------------- UDP Send --------------------------
def udp_send_hex_data(target_ip: str, target_port: int, hex_str: str) -> bool:
    clean_hex = clean_hex_string(hex_str)
    try:
        send_data = bytes.fromhex(clean_hex)
    except ValueError as exc:
        print(f"[ERROR] HEX format error: {exc}")
        return False

    udp_socket = None
    try:
        udp_socket = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        udp_socket.sendto(send_data, (target_ip, target_port))
        print(f"[SEND] {clean_hex} -> {target_ip}:{target_port}")
        return True
    except socket.error as exc:
        print(f"[ERROR] UDP communication error: {exc}")
        return False
    finally:
        try:
            if udp_socket:
                udp_socket.close()
        except Exception:
            pass


# -------------------------- UDP Server Thread --------------------------
def udp_server_thread(sensor_cfg: dict):
    sensor = sensor_cfg["name"]
    listen_port = sensor_cfg["udp_listen_port"]

    udp_socket = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    udp_socket.bind(("0.0.0.0", listen_port))
    print(f"UDP Server started for {sensor} on 0.0.0.0:{listen_port}")

    table = SENSOR_TABLES.get(sensor)

    try:
        while True:
            recv_data, sender_addr = udp_socket.recvfrom(UDP_BUFFER_SIZE)
            parsed = parse_modbus_frame(recv_data, sender_addr)
            parsed["sensor"] = sensor
            parsed["listen_port"] = listen_port

            if table:
                table.insert(parsed)

            q = CAPTURE_QUEUES.get(sensor)
            if q:
                if q.full():
                    try:
                        q.get_nowait()
                    except Exception:
                        pass
                try:
                    q.put_nowait(parsed)
                except Exception:
                    pass

            slave = parsed["modbus"]["slave_address"]
            fc = parsed["modbus"]["function_code"]
            msg_type = parsed["modbus"]["message_type"]
            fields = parsed["modbus"]["fields"] or {}

            if msg_type in ("response", "request_or_response"):
                if fc in (3, 4, 6, 16):
                    pending = None

                    if fc == 6:
                        key = _pending_key(sensor, slave, 6)
                        with PENDING_LOCK:
                            has_pending = bool(PENDING.get(key))
                        if has_pending:
                            pending = match_pending(sensor, slave, 6, fields)
                    else:
                        pending = match_pending(sensor, slave, fc, fields)

                    if pending:
                        parsed["request_context"] = pending.context

                        if fc in (3, 4) and parsed["modbus"]["message_type"] == "response":
                            start_addr = pending.context.get("start_addr")
                            regs = parsed["modbus"]["fields"].get("register_data_u16", [])
                            if isinstance(start_addr, int) and regs:
                                decoded = decode_registers(fc, start_addr, regs)
                                parsed["modbus"]["fields"]["decoded"] = decoded

                                known_vals = [x for x in decoded if x.get("known")]
                                if known_vals:
                                    parsed["modbus"]["fields"]["summary"] = {
                                        kv["name"]: f'{kv["value"]}{kv["unit"]}'
                                        for kv in known_vals
                                    }

                        pending.fulfill(parsed)

            elif msg_type == "exception_response":
                orig_fc = fields.get("original_function_code")
                if orig_fc in (3, 4, 6, 16):
                    pending = match_pending(sensor, slave, orig_fc, fields)
                    if pending:
                        parsed["request_context"] = pending.context
                        pending.fulfill(parsed)

            print(json.dumps(parsed, ensure_ascii=False, indent=2))

    except KeyboardInterrupt:
        print(f"\nUDP Server stopping for {sensor} (KeyboardInterrupt)...")
    except Exception as exc:
        print(f"\nUDP Server stopping for {sensor} (Exception): {exc}")
    finally:
        try:
            udp_socket.close()
        except Exception:
            pass
        print(f"UDP Server closed for {sensor}")


# -------------------------- Flask App --------------------------
app = Flask(__name__)
CORS(app, resources={r"/api/*": {
    "origins": "*",
    "allow_headers": "Content-Type",
    "methods": ["GET", "POST", "OPTIONS"],
}})


@app.before_request
def handle_options():
    if request.method == "OPTIONS":
        response = jsonify({})
        response.headers["Access-Control-Allow-Origin"] = "*"
        response.headers["Access-Control-Allow-Methods"] = "GET, POST, OPTIONS"
        response.headers["Access-Control-Allow-Headers"] = "Content-Type"
        return response, 200


@app.route("/api/modbus/data", methods=["GET"])
def get_modbus_data():
    sensor = request.args.get("sensor")
    get_all = request.args.get("all", "false").lower() == "true"

    if sensor:
        if sensor not in CAPTURE_QUEUES:
            return jsonify({"status": "error", "code": 400, "message": f"Unknown sensor: {sensor}", "data": None}), 400
        q = CAPTURE_QUEUES[sensor]
        data_list = []
        if get_all:
            while not q.empty():
                data_list.append(q.get())
        else:
            if not q.empty():
                try:
                    data_list.append(q.queue[-1])
                except Exception:
                    pass
        return jsonify({"status": "success", "code": 200, "message": f"Fetched {len(data_list)} captured frame(s)", "data": data_list}), 200

    data = []
    for name, q in CAPTURE_QUEUES.items():
        if not q.empty():
            try:
                data.append(q.queue[-1])
            except Exception:
                pass
    return jsonify({"status": "success", "code": 200, "message": f"Fetched {len(data)} latest frame(s) from all sensors", "data": data}), 200


@app.route("/api/data", methods=["POST", "OPTIONS"])
def api_send_and_wait():
    try:
        request_data = request.get_json(force=True, silent=True)
        if not isinstance(request_data, dict):
            return jsonify({"status": "error", "code": 400, "message": "Only JSON object is supported", "data": None}), 400

        sensor = request_data.get("sensor")
        if not sensor or not isinstance(sensor, str):
            return jsonify({"status": "error", "code": 400, "message": "Missing field: sensor (e.g. com3/com4)", "data": None}), 400
        sensor = sensor.strip()
        cfg = SENSOR_MAP.get(sensor)
        if not cfg:
            return jsonify({"status": "error", "code": 400, "message": f"Unknown sensor: {sensor}", "data": None}), 400

        conversion = build_modbus_request(request_data)
        if not conversion["success"]:
            return jsonify({"status": "error", "code": 400, "message": conversion["error"], "data": None}), 400

        target_ip = cfg["target_ip"]
        target_port = cfg["target_port"]
        timeout_s = float(request_data.get("timeout_s", 10))

        ctx = {
            "sensor": sensor,
            "slave_id": conversion["context"]["slave_id"],
            "function_code": conversion["context"]["function_code"],
            "start_addr": conversion["context"].get("start_addr"),
            "reg_count": conversion["context"].get("reg_count"),
            "register_addr": conversion["context"].get("register_addr"),
            "value": conversion["context"].get("value"),
            "values": conversion["context"].get("values"),
            "target_ip": target_ip,
            "target_port": target_port,
            "udp_listen_port": cfg["udp_listen_port"],
            "sent_at": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
        }

        pending = PendingRequest(context=ctx, timeout_s=timeout_s)
        add_pending(pending)

        if not udp_send_hex_data(target_ip, target_port, conversion["modbus_hex"]):
            return jsonify({"status": "error", "code": 500, "message": "Failed to send UDP data", "data": None}), 500

        try:
            response_frame = pending.wait()
        except queue.Empty:
            return jsonify({
                "status": "error",
                "code": 504,
                "message": "Timeout waiting for Modbus response",
                "data": drop_none({
                    "request": request_data,
                    "request_context": ctx,
                    "modbus_hex": conversion["modbus_hex"],
                }),
            }), 504

        return jsonify(drop_none({
            "status": "success",
            "code": 200,
            "message": "OK",
            "data": {
                "request": request_data,
                "request_context": ctx,
                "modbus_hex": conversion["modbus_hex"],
                "response": response_frame,
            }
        })), 200

    except Exception as exc:
        return jsonify({"status": "error", "code": 500, "message": f"Server error: {exc}", "data": None}), 500


@app.route("/health", methods=["GET"])
def health_check():
    with PENDING_LOCK:
        pending_total = sum(len(v) for v in PENDING.values())
        pending_by_sensor = {}
        for s in SENSOR_MAP.keys():
            pending_by_sensor[s] = sum(len(v) for (sen, _, _), v in PENDING.items() if sen == s)

    return jsonify({
        "status": "healthy",
        "http_server_port": HTTP_PORT,
        "sensors": [
            {
                "name": s["name"],
                "udp_listen_port": s["udp_listen_port"],
                "target_ip": s["target_ip"],
                "target_port": s["target_port"],
                "db_path": s["db_path"],
                "capture_queue_size": CAPTURE_QUEUES[s["name"]].qsize(),
                "pending_requests": pending_by_sensor.get(s["name"], 0),
            }
            for s in SENSORS
        ],
        "pending_requests_total": pending_total,
    }), 200


def http_server_thread():
    print(f"HTTP Server starting on {HTTP_HOST}:{HTTP_PORT}")
    app.run(host=HTTP_HOST, port=HTTP_PORT, debug=False, use_reloader=False)


if __name__ == "__main__":
    threads = []
    for cfg in SENSORS:
        t = threading.Thread(target=udp_server_thread, args=(cfg,), name=f"UDP-{cfg['name']}", daemon=True)
        t.start()
        threads.append(t)

    http_thread = threading.Thread(target=http_server_thread, name="HTTP-Server-Thread", daemon=True)
    http_thread.start()

    try:
        for t in threads:
            t.join()
        http_thread.join()
    except KeyboardInterrupt:
        print("\nMain program: stopping servers...")
        print("Program exited gracefully")
