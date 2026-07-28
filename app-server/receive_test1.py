import socket
import struct
import time
import select

TARGET_IP = "172.28.60.101"
TARGET_PORT = 6663

# 回包模式：
# "source"：回包回到请求源端口（同一个发送socket能收）
# "fixed" ：回包固定发到本机8884（需要监听8884）
REPLY_MODE = "fixed"
LISTEN_PORT = 8883

TIMEOUT = 5.0



# 3) 追加：读温度：sid=01（CRC 按说明书：600A）
READ_TEMP_SID_01 = "010400010001600A"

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

def check_crc(frame: bytes) -> bool:
    if len(frame) < 5:
        return False
    recv_crc = struct.unpack("<H", frame[-2:])[0]
    calc_crc = crc16_modbus(frame[:-2])
    return recv_crc == calc_crc

def drain(sock, rounds=30):
    sock.setblocking(False)
    for _ in range(rounds):
        r, _, _ = select.select([sock], [], [], 0)
        if not r:
            break
        try:
            sock.recvfrom(4096)
        except Exception:
            break

def recv_one(s_send, s_listen, expect_sid: int, timeout: float):
    deadline = time.monotonic() + timeout
    socks = [s_send] if REPLY_MODE == "source" else [s_listen]

    while time.monotonic() < deadline:
        r, _, _ = select.select(socks, [], [], 0.2)
        for s in r:
            data, addr = s.recvfrom(4096)
            if len(data) < 2:
                continue
            if data[0] != expect_sid:
                continue
            return data, addr, ("SOURCE-PORT" if s is s_send else f"FIXED-PORT:{LISTEN_PORT}")
    return None, None, None

def parse_temp(frame: bytes):
    # 期望：sid 04 02 HH LL CRC CRC
    if len(frame) != 7:
        return None
    if frame[1] != 0x04 or frame[2] != 0x02:
        return None
    raw = (frame[3] << 8) | frame[4]
    if raw & 0x8000:
        raw -= 0x10000
    return raw / 10.0

def send_and_print(s_send, s_listen, expect_sid: int, hex_str: str, label: str):
    req = bytes.fromhex(hex_str)

    if REPLY_MODE == "fixed":
        drain(s_listen)
    else:
        drain(s_send)

    print(f"[SEND] {label} -> {TARGET_IP}:{TARGET_PORT} hex={hex_str}")
    s_send.sendto(req, (TARGET_IP, TARGET_PORT))

    resp, addr, via = recv_one(s_send, s_listen, expect_sid=expect_sid, timeout=TIMEOUT)
    if resp is None:
        print(f"[TIMEOUT] {label} (expect sid={expect_sid:02X})")
        return None

    resp_hex = resp.hex().upper()
    crc_ok = check_crc(resp)
    print(f"[RECV] {label} via={via} from={addr} hex={resp_hex} crc={'OK' if crc_ok else 'BAD'}")
    if not crc_ok:
        return None

    t = parse_temp(resp)
    if t is not None:
        print(f"[PARSE] {label} temperature = {t:.1f} °C")
    return resp

def main():
    s_send = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    s_send.setblocking(False)

    s_listen = None
    if REPLY_MODE == "fixed":
        s_listen = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        s_listen.bind(("0.0.0.0", LISTEN_PORT))
        s_listen.setblocking(False)

    try:
        # 1) 写地址 01 -> 02
        resp1 = send_and_print(
            s_send, s_listen,
            expect_sid=0x01,
            hex_str=WRITE_ADDR_01_TO_02,
            label="WRITE addr 01->02 (06@0101)"
        )
        if resp1 is None:
            print("写地址没收到回包：不要继续做读温度测试（避免误判）。")
            return

        # 按说明书：成功时回显同一帧
        if resp1.hex().upper() != WRITE_ADDR_01_TO_02:
            print("[WARN] 写地址响应不是完全回显，但仍可能写成功；继续做后续验证。")

        # 给设备一点时间切换地址
        time.sleep(0.3)

        # 2) 用新地址 02 读温度
        send_and_print(
            s_send, s_listen,
            expect_sid=0x02,
            hex_str=READ_TEMP_SID_02,
            label="READ temp (sid=02) (04@0001)"
        )

        # 3) 追加：再用旧地址 01 读温度（验证是否已不再响应 01）
        # 如果地址真的改成 02，这一步大概率 TIMEOUT，这是“正常现象”
        send_and_print(
            s_send, s_listen,
            expect_sid=0x01,
            hex_str=READ_TEMP_SID_01,
            label="READ temp (sid=01) verify old addr (04@0001)"
        )

    finally:
        s_send.close()
        if s_listen:
            s_listen.close()

if __name__ == "__main__":
    main()
