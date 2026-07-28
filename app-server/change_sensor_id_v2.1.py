import socket
import struct
import time
import select

TARGET_IP = "172.28.60.101"
TARGET_PORT = 6664
LISTEN_PORT = 8884


# Mapping menu choices to HEX commands
MENU_CMDS = {
    "1": "010400010002200B", # Read sensor 1
#    "2": "010601010003D830", # Change sensor to 3
    "2": "01060101000399F7", # Change sensor to 3
    "3": "03040001000221E9", # Read sensor 3
#    "4": "010601010004D830", # Change sensor to 4
    "4": "010601010004D835", # Change sensor to 4
    "5": "040400010002205E"  # Read sensor 4
}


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
    if len(frame) < 5: return False
    recv_crc = struct.unpack("<H", frame[-2:])[0]
    calc_crc = crc16_modbus(frame[:-2])
    return recv_crc == calc_crc

def send_modbus_command(hex_str, timeout=5.0):
    """Sends a specific hex command and listens for the response."""
    send_data = bytes.fromhex(hex_str)

    s_send = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    s_listen = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    s_listen.bind(("0.0.0.0", LISTEN_PORT))

    s_send.setblocking(False)
    s_listen.setblocking(False)

    try:
        s_send.sendto(send_data, (TARGET_IP, TARGET_PORT))
        print(f"\n>>> Sent: {hex_str}")

        deadline = time.time() + timeout
        while time.time() < deadline:
            rlist, _, _ = select.select([s_send, s_listen], [], [], 0.5)
            for sock in rlist:
                data, addr = sock.recvfrom(2048)
                print(f"RECV: {data.hex().upper()} | CRC: {'OK' if check_crc(data) else 'BAD'}")
                return # Exit after first response
        print("❌ Timeout: No reply received.")
    finally:
        s_send.close()
        s_listen.close()

if __name__ == "__main__":
    while True:
        print("\n--- Sensor Control Menu ---")
        print("1: Read Sensor 1")
        print("2: Set Sensor to Slave-ID-3")
        print("3: Read Sensor 3")
        print("4: Set Sensor to Slave-ID-4")
        print("5: Read Sensor 4")
        print("q: Quit")

        choice = input("Select an option: ").lower()


        if choice == 'q':
            break
        elif choice in MENU_CMDS:
            send_modbus_command(MENU_CMDS[choice])
        else:
            print("Invalid choice, please try again.")
