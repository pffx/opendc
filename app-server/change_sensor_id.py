import socket
import struct
import time
import select

TARGET_IP = "135.251.214.98"
TARGET_PORT = 6664

# If your gateway always replies to a fixed local port, it is usually 8884
LISTEN_PORT = 8884

TEST_HEX = "010400010002200B"  #  -> read sensor 1
#TEST_HEX = "010400010001600A"  # 01 04 0001 0001 + CRC(600A) -> read sensor 1
#TEST_HEX = "01060101000399F7"  # change sensor to 3
#TEST_HEX = "010601010003D830"  # change sensor to 3
#TEST_HEX = "030400010002200B"  # 01 04 0001 0001 + CRC(600A) -> read sensor 3
#TEST_HEX = "010601010004D835"  # change sensor to 4
#TEST_HEX = "010400010004D835"  # 01 04 0001 0001 + CRC(600A) -> read sensor 4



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

def parse_temp_resp(frame: bytes):
    # Expected: 01 04 02 HH LL CRC CRC
    if len(frame) < 7:
        return None
    if frame[1] != 0x04:
        return None
    byte_count = frame[2]
    if byte_count != 2 or len(frame) != 5 + byte_count:
        return None
    raw = (frame[3] << 8) | frame[4]
    # Some devices encode temperature as signed int16 (for negative values),
    # so handling it as int16 is safer.
    if raw & 0x8000:
        raw = raw - 0x10000
    return raw / 10.0

def test_both_modes(timeout=20.0):
    send_data = bytes.fromhex(TEST_HEX)

    # Socket1: used for sending (may also receive replies sent back to the source port)
    s_send = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    s_send.setblocking(False)

    # Socket2: listen on a fixed local port (e.g., 8884)
    s_listen = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    s_listen.bind(("0.0.0.0", LISTEN_PORT))
    s_listen.setblocking(False)

    print(f"Send to: {TARGET_IP}:{TARGET_PORT} | Listen on fixed local port: {LISTEN_PORT}")
    print(f"SEND HEX: {TEST_HEX}")

    try:
        s_send.sendto(send_data, (TARGET_IP, TARGET_PORT))
        print(">>> Sent. Waiting for reply (may return to source port or to the fixed port)...")

        deadline = time.time() + timeout
        got_any = False

        while time.time() < deadline:
            rlist, _, _ = select.select([s_send, s_listen], [], [], 0.5)
            for sock in rlist:
                data, addr = sock.recvfrom(2048)
                got_any = True
                src = "SOURCE-PORT" if sock is s_send else f"FIXED-PORT:{LISTEN_PORT}"
                print(f"\n[RECV via {src}] from {addr} | HEX: {data.hex().upper()}")

                ok = check_crc(data)
                print(f"CRC: {'OK' if ok else 'BAD'}")
                if ok:
                    temp = parse_temp_resp(data)
                    if temp is not None:
                        print(f"Parsed temperature: {temp:.1f} °C")

            if got_any:
                break

        if not got_any:
            print("\n❌ Timeout: no UDP reply received in either mode.")

    finally:
        s_send.close()
        s_listen.close()

if __name__ == "__main__":
    test_both_modes()
