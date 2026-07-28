import socket
import json
import struct
import threading
import queue
from flask import Flask, request, jsonify
from datetime import datetime
from flask_cors import CORS
from tinydb import TinyDB, Query

# -------------------------- Global Configuration --------------------------
MODBUS_DATA_QUEUE = queue.Queue(maxsize=247)
UDP_LISTEN_PORT = 8884
UDP_BUFFER_SIZE = 1024
HTTP_HOST = "0.0.0.0"
HTTP_PORT = 35088

# Initialize Database (Restored from your original)
db = TinyDB('modbus_db_com4.json')
modbus_table = db.table('modbus_records')

# CPE/Sensor Config [cite: 111, 125]
TARGET_IP = "172.28.60.101"
TARGET_PORT = 6664
# Default command: Slave 01, Func 04, Reg 01, Count 02 
DEFAULT_HEX_CMD = "010400010002200B"

# Modbus CRC16 Table
CRC16_TABLE = [
    0x0000, 0xC0C1, 0xC181, 0x0140, 0xC301, 0x03C0, 0x0280, 0xC241,
    0xC601, 0x06C0, 0x0780, 0xC741, 0x0500, 0xC5C1, 0xC481, 0x0440,
    0xCC01, 0x0CC0, 0x0D80, 0xCD41, 0x0F00, 0xCFC1, 0xCE81, 0x0E40,
    0x0A00, 0xCAC1, 0xCB81, 0x0B40, 0xC901, 0x09C0, 0x0880, 0xC841,
    0xD801, 0x18C0, 0x1980, 0xD941, 0x1B00, 0xDBC1, 0xDA81, 0x1A40,
    0x1E00, 0xDEC1, 0xDF81, 0x1F40, 0xDD01, 0x1DC0, 0x1C80, 0xDC41,
    0x1400, 0xD4C1, 0xD581, 0x1540, 0xD701, 0x17C0, 0x1680, 0xD641,
    0xD201, 0x12C0, 0x1380, 0xD341, 0x1100, 0xD1C1, 0xD081, 0x1040,
    0xF001, 0x30C0, 0x3180, 0xF141, 0x3300, 0xF3C1, 0xF281, 0x3240,
    0x3600, 0xF6C1, 0xF781, 0x3740, 0xF501, 0x35C0, 0x3480, 0xF441,
    0x3C00, 0xFCC1, 0xFD81, 0x3D40, 0xFF01, 0x3FC0, 0x3E80, 0xFE41,
    0xFA01, 0x3AC0, 0x3B80, 0xFB41, 0x3900, 0xF9C1, 0xF881, 0x3840,
    0x2800, 0xE8C1, 0xE981, 0x2940, 0xEB01, 0x2BC0, 0x2A80, 0xEA41,
    0x2E00, 0xEEC1, 0xEF81, 0x2F40, 0xED01, 0x2DC0, 0x2C80, 0xEC41,
    0xE401, 0x24C0, 0x2580, 0xE541, 0x2700, 0xE7C1, 0xE681, 0x2640,
    0x2200, 0xE2C1, 0xE381, 0x2340, 0xE101, 0x21C0, 0x2080, 0xE041,
    0xA001, 0x60C0, 0x6180, 0xA141, 0x6300, 0xA3C1, 0xA281, 0x6240,
    0x6600, 0xA6C1, 0xA781, 0x6740, 0xA501, 0x65C0, 0x6480, 0xA441,
    0x6C00, 0xACC1, 0xAD81, 0x6D40, 0xAF01, 0x6FC0, 0x6E80, 0xAE41,
    0xAA01, 0x6AC0, 0x6B80, 0xAB41, 0x6900, 0xA9C1, 0xA881, 0x6840,
    0x7800, 0xB8C1, 0xB981, 0x7940, 0xBB01, 0x7BC0, 0x7A80, 0xBA41,
    0x7E00, 0xBEC1, 0xBF81, 0x7F40, 0xBD01, 0x7DC0, 0x7C80, 0xBC41,
    0xB401, 0x74C0, 0x7580, 0xB541, 0x7700, 0xB7C1, 0xB681, 0x7640,
    0x7200, 0xB2C1, 0xB381, 0x7340, 0xB101, 0x71C0, 0x7080, 0xB041,
    0x5000, 0x90C1, 0x9181, 0x5140, 0x9301, 0x53C0, 0x5280, 0x9241,
    0x9601, 0x56C0, 0x5780, 0x9741, 0x5500, 0x95C1, 0x9481, 0x5440,
    0x5C00, 0x9CC1, 0x9D81, 0x5D40, 0x9F01, 0x5FC0, 0x5E80, 0x9E41,
    0x9A01, 0x5AC0, 0x5B80, 0x9B41, 0x5900, 0x99C1, 0x9881, 0x5840,
    0x8801, 0x48C0, 0x4980, 0x8941, 0x4B00, 0x8BC1, 0x8A81, 0x4A40,
    0x4E00, 0x8EC1, 0x8F81, 0x4F40, 0x8D01, 0x4DC0, 0x4C80, 0x8C41,
    0x4400, 0x84C1, 0x8581, 0x4540, 0x8701, 0x47C0, 0x4680, 0x8641,
    0x8201, 0x42C0, 0x4380, 0x8341, 0x4100, 0x81C1, 0x8081, 0x4040
]

def modbus_crc16(data: bytes) -> int:
    crc = 0xFFFF
    for byte in data:
        crc = (crc >> 8) ^ CRC16_TABLE[(crc ^ byte) & 0xFF]
    return crc & 0xFFFF

# -------------------------- XY-MD03 Parsing Logic --------------------------
def parse_modbus_04(data: bytes, sender_addr: tuple) -> dict:
    """Updated to parse Input Registers 0x04 per XY-MD03 Manual [cite: 100, 103, 127]"""
    parse_result = {
        "status": "success",
        "timestamp": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
        "raw_hex": data.hex().upper(),
        "sender": f"{sender_addr[0]}:{sender_addr[1]}",
        "modbus_data": {}
    }

    if len(data) < 5:
        parse_result["status"] = "failed"
        parse_result["error"] = "Insufficient length"
        return parse_result

    # CRC Validation
    received_crc = struct.unpack('<H', data[-2:])[0]
    calculated_crc = modbus_crc16(data[:-2])
    if received_crc != calculated_crc:
        parse_result["status"] = "failed"
        parse_result["error"] = "CRC Check Failure"
        return parse_result

    func_code = data[1]
    
    # Per Manual Page 5: Response for Temperature and Humidity [cite: 127]
    if func_code == 0x04 and len(data) == 9:
        # Temperature (2 bytes) [cite: 114, 127]
        raw_temp = struct.unpack('>h', data[3:5])[0] 
        # Humidity (2 bytes) [cite: 121, 127]
        raw_humi = struct.unpack('>H', data[5:7])[0] 
        
        parse_result["modbus_data"] = {
            "temperature": round(raw_temp / 10.0, 1), # 
            "humidity": round(raw_humi / 10.0, 1),    # [cite: 122]
            "unit": "Celsius / %RH"
        }
        # Insert into TinyDB
        modbus_table.insert(parse_result)
    else:
        parse_result["status"] = "failed"
        parse_result["error"] = "Unsupported function or packet length"

    return parse_result

# -------------------------- UDP / HTTP Logic (Full Original Structure) --------------------------
def udp_send_hex_data(target_ip=TARGET_IP, target_port=TARGET_PORT, hex_str=DEFAULT_HEX_CMD):
    try:
        send_data = bytes.fromhex(hex_str)
        udp_socket = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        udp_socket.sendto(send_data, (target_ip, target_port))
        print(f"UDP Sent: {hex_str} to {target_ip}:{target_port}")
    except Exception as e:
        print(f"UDP Send Error: {e}")
    finally:
        udp_socket.close()

def udp_server_thread():
    udp_socket = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    udp_socket.bind(("0.0.0.0", UDP_LISTEN_PORT))
    print(f"UDP Listener active on port {UDP_LISTEN_PORT}")

    while True:
        try:
            recv_data, addr = udp_socket.recvfrom(UDP_BUFFER_SIZE)
            parsed = parse_modbus_04(recv_data, addr)
            if MODBUS_DATA_QUEUE.full():
                MODBUS_DATA_QUEUE.get()
            MODBUS_DATA_QUEUE.put(parsed)
            print(f"Processed data from {addr}")
        except Exception as e:
            print(f"UDP Server Loop Error: {e}")

app = Flask(__name__)
CORS(app)

@app.route('/api/data', methods=['POST', 'OPTIONS'])
def receive_post_data():
    if request.method == 'OPTIONS':
        return jsonify({}), 200
        
    try:
        # Trigger the read using the manual's specific command 
        udp_send_hex_data()
        
        # Wait for queue update (Original timeout was 10s)
        try:
            modbus_data = MODBUS_DATA_QUEUE.get(timeout=5)
            return jsonify({
                "status": "success",
                "code": 200,
                "data": modbus_data
            })
        except queue.Empty:
            return jsonify({"status": "error", "message": "Sensor timeout"}), 504

    except Exception as e:
        return jsonify({"status": "error", "message": str(e)}), 500

@app.route('/health', methods=['GET'])
def health():
    return jsonify({"status": "healthy", "queue": MODBUS_DATA_QUEUE.qsize()})

if __name__ == "__main__":
    t_udp = threading.Thread(target=udp_server_thread, daemon=True)
    t_udp.start()
    print(f"HTTP Server starting on {HTTP_PORT}...")
    app.run(host=HTTP_HOST, port=HTTP_PORT, debug=False, use_reloader=False)
