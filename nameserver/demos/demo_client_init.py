#!/usr/bin/env python3
"""
Demonstration of Extended Client Initialization Protocol
Shows both old (username only) and new (with IP/ports) handshake
"""

import socket
import sys

def connect_basic(username):
    """Old protocol: HELLO CLIENT <username>"""
    print(f"\n--- Basic Handshake (Backward Compatible) ---")
    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    sock.settimeout(5.0)
    sock.connect(('127.0.0.1', 8081))

    handshake = f"HELLO CLIENT {username}\n"
    print(f"Sending: {handshake.strip()}")
    sock.sendall(handshake.encode())

    response = sock.recv(1024).decode().strip()
    print(f"Received: {response}")

    sock.close()
    return response

def connect_extended(username, client_ip, nm_port, ss_port):
    """New protocol: HELLO CLIENT <username> <ip> <nm_port> <ss_port>"""
    print(f"\n--- Extended Handshake (With Ports) ---")
    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    sock.settimeout(5.0)
    sock.connect(('127.0.0.1', 8081))

    handshake = f"HELLO CLIENT {username} {client_ip} {nm_port} {ss_port}\n"
    print(f"Sending: {handshake.strip()}")
    sock.sendall(handshake.encode())

    response = sock.recv(1024).decode().strip()
    print(f"Received: {response}")

    sock.sendall(b"LIST\n")
    list_response = sock.recv(4096).decode()
    print(f"\nUser registry contains:")
    for line in list_response.split('\n'):
        if line.startswith('->'):
            print(f"  {line}")

    sock.close()
    return response

def main():
    print("="*60)
    print("EXTENDED CLIENT INITIALIZATION DEMO")
    print("="*60)

    try:
        test_sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        test_sock.settimeout(2)
        test_sock.connect(('127.0.0.1', 8081))
        test_sock.close()
        print("✓ Server is running on port 8081\n")
    except:
        print("✗ ERROR: Server is not running on port 8081")
        print("Please start the server with: ./nameserver")
        sys.exit(1)

    try:
        connect_basic("simple_user")
    except Exception as e:
        print(f"Error: {e}")

    try:
        connect_extended("full_user", "192.168.1.100", 10001, 10002)
    except Exception as e:
        print(f"Error: {e}")

    print("\n" + "="*60)
    print("Check nameserver.log for detailed registration info:")
    print("  grep 'full_user' nameserver.log")
    print("="*60)

if __name__ == '__main__':
    main()
