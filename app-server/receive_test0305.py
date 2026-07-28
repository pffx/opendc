import socket
import struct
import time
import select
from typing import Optional, List, Tuple

TARGET_IP = "172.28.60.101"
TARGET_PORT = 6664

# Listen port for gateway replies
LISTEN_PORT = 8884

# Timeout per ID scan (seconds)
TIMEOUT = 2.0

RECV_ALL_UNTIL_TIMEOUT = False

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

def crc_check_status(frame: bytes) -> str:
    if len(frame) < 5:
        return "TOO_SHORT"
    calc = crc16_modbus(frame[:-2])
    lohi = frame[-2] | (frame[-1] << 8)
    hilo = (frame[-2] << 8) | frame[-1]
    if lohi == calc: return "OK_LOHI"
    if hilo == calc: return "OK_HILO"
    return "BAD"

def pretty_hex(b: bytes) -> str:
    return " ".join(f"{x:02X}" for x in b)

def try_parse_modbus_rtu_frame(frame: bytes) -> Optional[str]:
    if len(frame) < 5: return None

    slave = frame[0]
    fc = frame[1]

    if fc & 0x80:
        if len(frame) >= 5:
            return f"Modbus Exception: slave={slave} fc=0x{fc:02X} ex=0x{frame[2]:02X}"
        return None

    if fc in (0x03, 0x04):
        if len(frame) < 7: return None
        byte_count = frame[2]
        expected_len = 5 + byte_count
        info = f"Read Resp: slave={slave} fc=0x{fc:02X} bytes={byte_count}"
        
        if len(frame) == expected_len and byte_count >= 2:
            data_bytes = frame[3:3 + byte_count]
            regs = []
            for i in range(0, len(data_bytes), 2):
                if i + 1 < len(data_bytes):
                    regs.append((data_bytes[i] << 8) | data_bytes[i + 1])
            info += f" | regs={regs}"
            
            if regs:
                temp_c = regs[0] / 10.0
                info += f" -> [Parsed Temp: {temp_c} C]"
        return info

    return f"Basic Modbus: slave={slave} fc=0x{fc:02X} len={len(frame)}"

def find_rtu_frames_in_payload(payload: bytes, max_offsets: int = 32) -> List[Tuple[int, bytes, str, Optional[str]]]:
    results = []
    n = len(payload)
    for off in range(min(max_offsets, n)):
        frame = payload[off:]
        st = crc_check_status(frame)
        if st.startswith("OK_"):
            parsed = try_parse_modbus_rtu_frame(frame)
            results.append((off, frame, st, parsed))
    return results

def print_packet_detail(data: bytes, addr, via: str, local_port: int):
    ts = time.strftime("%H:%M:%S", time.localtime())
    print(f"  [{ts}] RECV via {via} | Length: {len(data)} bytes")
    print(f"  HEX: {pretty_hex(data)}")
    
    parsed_whole = try_parse_modbus_rtu_frame(data)
    if parsed_whole:
        print(f"  Parse: {parsed_whole}")
    else:
        found = find_rtu_frames_in_payload(data, max_offsets=64)
        if found:
            for off, frame, st, parsed in found[:1]: 
                if parsed:
                    print(f"  Parse(offset {off}): {parsed}")

def build_read_temp_request(slave_id: int) -> bytes:
    pdu = struct.pack(">BBHH", slave_id, 0x04, 0x0001, 0x0001)
    crc = crc16_modbus(pdu)
    frame = pdu + struct.pack("<H", crc)
    return frame

def main():
    s_send = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    s_send.bind(("0.0.0.0", 0))
    s_send.setblocking(False)

    s_listen = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    s_listen.bind(("0.0.0.0", LISTEN_PORT))
    s_listen.setblocking(False)

    print(f"Target Gateway: {TARGET_IP}:{TARGET_PORT}")
    print("=" * 60)
    print("Scanning Sensor IDs 1 to 5 for Temperature...")
    print("=" * 60)

    try:
        for target_id in range(1, 6):
            send_data = build_read_temp_request(target_id)
            print(f"\nTesting ID: {target_id} | TX: {pretty_hex(send_data)}")
            
            s_send.sendto(send_data, (TARGET_IP, TARGET_PORT))
            
            deadline = time.time() + TIMEOUT
            got_any = False

            while time.time() < deadline:
                rlist, _, _ = select.select([s_send, s_listen], [], [], 0.5)
                if not rlist: continue

                for sock in rlist:
                    data, addr = sock.recvfrom(4096)
                    got_any = True
                    if sock is s_send:
                        via = "SOURCE-PORT"
                        local_port = s_send.getsockname()[1]
                    else:
                        via = f"FIXED-PORT:{LISTEN_PORT}"
                        local_port = s_listen.getsockname()[1]

                    print_packet_detail(data, addr, via, local_port)

                if got_any and not RECV_ALL_UNTIL_TIMEOUT:
                    break

            if not got_any:
                print(f"  -> Timeout: ID {target_id} no response.")
                
            time.sleep(0.5)

    finally:
        s_send.close()
        s_listen.close()
        print("\nScan Finished.")

if __name__ == "__main__":
    main()