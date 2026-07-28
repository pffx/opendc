import socket
import struct
import time
import select
import json
import os

# ============== 配置区（从 config.json 加载） ==============
def _load_config():
    config_path = os.path.join(os.path.dirname(__file__), "config.json")
    with open(config_path, encoding="utf-8") as f:
        return json.load(f)

_cfg = _load_config()
TARGET_IP = _cfg["ont_gateway_ip"]
TARGET_PORT = _cfg["ont_udp_port"]
LISTEN_PORT = _cfg["listener_port"]

PER_ADDR_TIMEOUT = 2.0
SID_START = 1
SID_END = 247

STOP_ON_FIRST_HIT = True

# 探测顺序：先读 0x0101（地址寄存器），再读 0x0001（温度）
PROBES = [
    ("READ_0101", 0x03, 0x0101, 0x0001),
    ("READ_TEMP", 0x04, 0x0001, 0x0001),
]

# ============== CRC16(Modbus RTU) ==============
def crc16_modbus(data: bytes) -> int:
    crc = 0xFFFF
    for b in data:
        crc ^= b
        for _ in range(8):
            if crc & 1:
                crc >>= 1
                crc ^= 0xA001
            else:
                crc >>= 1
    return crc & 0xFFFF

def append_crc(frame_wo_crc: bytes) -> bytes:
    return frame_wo_crc + struct.pack("<H", crc16_modbus(frame_wo_crc))

def check_crc(frame: bytes) -> bool:
    if len(frame) < 5:
        return False
    recv_crc = struct.unpack("<H", frame[-2:])[0]
    calc_crc = crc16_modbus(frame[:-2])
    return recv_crc == calc_crc

# ============== 解析响应 ==============
def parse_exception(frame: bytes):
    # 异常响应：[sid][fc|0x80][exc_code][crc_lo][crc_hi]
    if len(frame) != 5:
        return None
    fc = frame[1]
    if (fc & 0x80) == 0:
        return None
    return (fc & 0x7F), frame[2]

def parse_read_holding_0101(frame: bytes):
    # 正常响应（读1个保持寄存器）：[sid][03][02][hi][lo][crc_lo][crc_hi]
    if len(frame) != 7:
        return None
    if frame[1] != 0x03 or frame[2] != 0x02:
        return None
    return (frame[3] << 8) | frame[4]

def parse_read_input_temp(frame: bytes):
    # 正常温度响应（读1个输入寄存器）：[sid][04][02][hi][lo][crc_lo][crc_hi]
    if len(frame) != 7:
        return None
    if frame[1] != 0x04 or frame[2] != 0x02:
        return None
    raw = (frame[3] << 8) | frame[4]
    if raw & 0x8000:
        raw -= 0x10000
    return raw / 10.0

# ============== 清空残留包，避免串包 ==============
def drain_sockets(socks, max_rounds=50):
    for _ in range(max_rounds):
        r, _, _ = select.select(socks, [], [], 0)
        if not r:
            break
        for s in r:
            try:
                s.recvfrom(4096)
            except Exception:
                pass

def fmt_sockname(sock: socket.socket) -> str:
    try:
        ip, port = sock.getsockname()
        return f"{ip}:{port}"
    except Exception:
        return "?:?"

# ============== 单次探测：发送 + 等待回包，并打印全量信息 ==============
def send_probe_and_log(s_send, s_listen, sid: int, probe_label: str, fc: int, start_addr: int, count: int, timeout: float):
    # 构造请求帧（不含CRC）：[sid][fc][start_addr][count]
    req_wo_crc = struct.pack("!BBHH", sid, fc, start_addr, count)
    req = append_crc(req_wo_crc)
    sent_hex = req.hex().upper()

    # 发送前清掉旧包
    drain_sockets([s_send, s_listen])

    # 发送
    s_send.sendto(req, (TARGET_IP, TARGET_PORT))

    # 打印发送信息（每次必打印）
    print(
        f"[SEND] sid={sid:03d} probe={probe_label} "
        f"-> {TARGET_IP}:{TARGET_PORT} | src={fmt_sockname(s_send)} | hex={sent_hex}"
    )

    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        rlist, _, _ = select.select([s_send, s_listen], [], [], 0.2)
        for sock in rlist:
            data, addr = sock.recvfrom(4096)

            # 只看 sid 匹配的包（你说只有一个设备，但扫 sid 时必须过滤）
            if len(data) < 2 or data[0] != sid:
                continue

            via = "SOURCE-PORT" if sock is s_send else f"FIXED-PORT:{LISTEN_PORT}"
            resp_hex = data.hex().upper()
            crc_ok = check_crc(data)

            # 基本回包信息
            line = (
                f"[RECV] sid={sid:03d} probe={probe_label} via={via} "
                f"from={addr[0]}:{addr[1]} | crc={'OK' if crc_ok else 'BAD'} | hex={resp_hex}"
            )

            # CRC 不对就别解析了
            if not crc_ok:
                print(line)
                return ("CRC_BAD", {"resp_hex": resp_hex})

            # 异常响应
            exc = parse_exception(data)
            if exc:
                base_fc, exc_code = exc
                print(line + f" | EXCEPTION base_fc=0x{base_fc:02X} exc=0x{exc_code:02X}")
                return ("EXCEPTION", {"base_fc": base_fc, "exc_code": exc_code, "resp_hex": resp_hex})

            # 正常解析
            if probe_label == "READ_0101":
                v0101 = parse_read_holding_0101(data)
                if v0101 is not None:
                    print(line + f" | 0x0101={v0101} (device addr)")
                    return ("HIT", {"reg_0101": v0101, "resp_hex": resp_hex})

            if probe_label == "READ_TEMP":
                temp = parse_read_input_temp(data)
                if temp is not None:
                    print(line + f" | temp={temp:.1f}C")
                    return ("HIT", {"temp": temp, "resp_hex": resp_hex})

            # 有回包但格式不符合预期
            print(line + " | OTHER_FORMAT")
            return ("OTHER", {"resp_hex": resp_hex})

    # 超时也必打印
    print(f"[TIMEOUT] sid={sid:03d} probe={probe_label} waited={timeout:.1f}s")
    return ("TIMEOUT", {})

# ============== 主扫描 ==============
def scan_sid_verbose():
    print("=== 逐条输出扫描（每次发送/接收/超时都打印）===")
    print(f"target={TARGET_IP}:{TARGET_PORT} | listen_fixed_port={LISTEN_PORT} | per_probe_timeout={PER_ADDR_TIMEOUT}s")
    print(f"scan sid: {SID_START}..{SID_END} | stop_on_first_hit={STOP_ON_FIRST_HIT}")
    print("probes:", ", ".join([p[0] for p in PROBES]))
    print()

    s_send = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    s_send.setblocking(False)

    s_listen = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    try:
        s_listen.bind(("0.0.0.0", LISTEN_PORT))
    except OSError as e:
        s_send.close()
        raise RuntimeError(
            f"无法绑定本地监听端口 {LISTEN_PORT}（可能被占用）：{e}\n"
            f"请停止占用该端口的程序，或修改 LISTEN_PORT。"
        )
    s_listen.setblocking(False)

    hit = None
    try:
        for sid in range(SID_START, SID_END + 1):
            for (label, fc, start_addr, cnt) in PROBES:
                status, info = send_probe_and_log(
                    s_send, s_listen, sid, label, fc, start_addr, cnt, PER_ADDR_TIMEOUT
                )
                if status == "HIT":
                    hit = (sid, label, info)
                    if STOP_ON_FIRST_HIT:
                        return hit
            # 给网关一点喘息
            time.sleep(0.02)
    finally:
        s_send.close()
        s_listen.close()

    return hit

if __name__ == "__main__":
    result = scan_sid_verbose()
    print("\n=== DONE ===")
    if result:
        sid, label, info = result
        print(f"FOUND: sid={sid} by {label} info={info}")
    else:
        print("NOT FOUND: all sid/probes timeout (check port/reply path/serial settings/baud)")
