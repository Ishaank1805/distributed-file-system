#!/usr/bin/env python3
"""
Interactive demo of READ, WRITE, STREAM, and EXEC commands
"""
import socket

def send_recv(sock, msg):
    """Send a message and receive response"""
    sock.sendall((msg + '\n').encode())
    return sock.recv(4096).decode().strip()

def main():
    print("=" * 70)
    print("INTERACTIVE DEMO: READ, WRITE, STREAM, EXEC Commands")
    print("=" * 70)

    print("\n[Step 1] Registering mock storage server on port 9000...")
    try:
        ss_sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        ss_sock.connect(('127.0.0.1', 8081))
        response = send_recv(ss_sock, "HELLO SS 9000 demo.txt script.sh data.json")
        print(f"  Server says: {response}")
        ss_sock.close()
    except Exception as e:
        print(f"  ERROR: {e}")
        return

    print("\n[Step 2] Connecting as user 'demo_user'...")
    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    sock.connect(('127.0.0.1', 8081))
    response = send_recv(sock, "HELLO CLIENT demo_user")
    print(f"  Server says: {response}")

    print("\n[Step 3] Creating file 'demo.txt'...")
    response = send_recv(sock, "CREATE demo.txt")
    print(f"  Server says: {response}")

    print("\n[Step 4] Using READ command...")
    print("  Command: READ demo.txt")
    response = send_recv(sock, "READ demo.txt")
    print(f"  Server says: {response}")
    if "OK CONNECT" in response:
        parts = response.split()
        ss_ip = parts[2]
        ss_port = parts[3]
        print(f"  → Client would now connect to {ss_ip}:{ss_port} to read the file")

    print("\n[Step 5] Using WRITE command...")
    print("  Command: WRITE demo.txt")
    response = send_recv(sock, "WRITE demo.txt")
    print(f"  Server says: {response}")
    if "OK CONNECT" in response:
        parts = response.split()
        ss_ip = parts[2]
        ss_port = parts[3]
        print(f"  → Client would now connect to {ss_ip}:{ss_port} to write the file")

    print("\n[Step 6] Using STREAM command...")
    print("  Command: STREAM demo.txt")
    response = send_recv(sock, "STREAM demo.txt")
    print(f"  Server says: {response}")
    if "OK CONNECT" in response:
        parts = response.split()
        ss_ip = parts[2]
        ss_port = parts[3]
        print(f"  → Client would now connect to {ss_ip}:{ss_port} to stream the file")
        print(f"  → Words would be displayed with 0.1 second delay")

    print("\n[Step 7] Using EXEC command...")
    print("  Command: EXEC demo.txt")
    response = send_recv(sock, "EXEC demo.txt")
    print(f"  Server says: {response}")
    if "OK CONNECT" in response:
        parts = response.split()
        ss_ip = parts[2]
        ss_port = parts[3]
        print(f"  → Client would now connect to {ss_ip}:{ss_port}")
        print(f"  → Storage server would execute file contents as shell commands")

    print("\n[Step 8] Testing access control...")
    print("  Creating private file...")
    response = send_recv(sock, "CREATE private.txt")
    print(f"  Server says: {response}")

    send_recv(sock, "QUIT")
    sock.close()

    print("\n  Connecting as 'other_user' (no access to private.txt)...")
    sock2 = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    sock2.connect(('127.0.0.1', 8081))
    response = send_recv(sock2, "HELLO CLIENT other_user")
    print(f"  Server says: {response}")

    print("  Attempting READ private.txt...")
    response = send_recv(sock2, "READ private.txt")
    print(f"  Server says: {response}")
    if "ERR" in response:
        print(f"  ✓ Access correctly denied!")

    send_recv(sock2, "QUIT")
    sock2.close()

    print("\n" + "=" * 70)
    print("DEMO COMPLETE!")
    print("=" * 70)
    print("\nKey Takeaways:")
    print("  • Nameserver acts as a metadata manager and connection broker")
    print("  • All file operations redirect client to storage server")
    print("  • Access control is enforced before redirection")
    print("  • Actual file I/O happens directly between client and storage server")
    print("\nNext Steps:")
    print("  • Implement storage server to handle actual file operations")
    print("  • Update client to parse CONNECT responses and open SS connections")
    print("  • Implement sentence locking for WRITE operations")
    print("=" * 70)

if __name__ == '__main__':
    try:
        test_sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        test_sock.connect(('127.0.0.1', 8081))
        test_sock.close()
        print("✓ Server is running\n")
    except:
        print("✗ Server is not running. Start it first:")
        print("  cd nameserver && ./nameserver")
        exit(1)

    main()
