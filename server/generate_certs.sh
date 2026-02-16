#!/bin/bash
# =============================================================================
# TLS Certificate Generator for POS MQTT Broker
# =============================================================================
#
# Generates:
#   1. CA certificate (self-signed) — ca.crt / ca.key
#   2. Server certificate (signed by CA) — server.crt / server.key
#   3. Client certificate (signed by CA) — client.crt / client.key
#
# Usage:
#   chmod +x generate_certs.sh
#   ./generate_certs.sh
#
# Output directory: ./certs/
#
# For production:
#   - Use a proper CA (e.g., Let's Encrypt, or your organization's PKI)
#   - Protect private keys with proper file permissions
#   - Rotate certificates periodically
# =============================================================================

set -euo pipefail

CERT_DIR="./certs"
DAYS_VALID=3650  # 10 years for POS infrastructure
CA_SUBJECT="/C=IN/ST=Gujarat/L=Ahmedabad/O=POS System/OU=IT/CN=POS Root CA"
SERVER_SUBJECT="/C=IN/ST=Gujarat/L=Ahmedabad/O=POS System/OU=IT/CN=pos-broker"
CLIENT_SUBJECT="/C=IN/ST=Gujarat/L=Ahmedabad/O=POS System/OU=Devices/CN=pos-device"

echo "=== POS TLS Certificate Generator ==="
echo ""

# Clean & create output directory
rm -rf "$CERT_DIR"
mkdir -p "$CERT_DIR"

# ── 1. Generate CA ──────────────────────────────────────────────────────────

echo "[1/3] Generating CA certificate..."
openssl genrsa -out "$CERT_DIR/ca.key" 4096
openssl req -new -x509 -days $DAYS_VALID \
    -key "$CERT_DIR/ca.key" \
    -out "$CERT_DIR/ca.crt" \
    -subj "$CA_SUBJECT"
echo "  -> $CERT_DIR/ca.crt (CA certificate)"
echo "  -> $CERT_DIR/ca.key (CA private key — KEEP SECURE)"

# ── 2. Generate Server Certificate ─────────────────────────────────────────

echo ""
echo "[2/3] Generating server certificate..."
openssl genrsa -out "$CERT_DIR/server.key" 2048

# Create server CSR with SAN (Subject Alternative Names)
cat > "$CERT_DIR/server.cnf" << EOF
[req]
default_bits = 2048
prompt = no
default_md = sha256
distinguished_name = dn
req_extensions = v3_req

[dn]
C = IN
ST = Gujarat
L = Ahmedabad
O = POS System
OU = IT
CN = pos-broker

[v3_req]
subjectAltName = @alt_names

[alt_names]
DNS.1 = pos-broker
DNS.2 = localhost
DNS.3 = *.local
IP.1 = 127.0.0.1
# Add your broker's actual LAN IP here:
# IP.2 = 192.168.1.100
EOF

openssl req -new \
    -key "$CERT_DIR/server.key" \
    -out "$CERT_DIR/server.csr" \
    -config "$CERT_DIR/server.cnf"

openssl x509 -req -days $DAYS_VALID \
    -in "$CERT_DIR/server.csr" \
    -CA "$CERT_DIR/ca.crt" \
    -CAkey "$CERT_DIR/ca.key" \
    -CAcreateserial \
    -out "$CERT_DIR/server.crt" \
    -extensions v3_req \
    -extfile "$CERT_DIR/server.cnf"

echo "  -> $CERT_DIR/server.crt (server certificate)"
echo "  -> $CERT_DIR/server.key (server private key)"

# ── 3. Generate Client Certificate (for mTLS) ──────────────────────────────

echo ""
echo "[3/3] Generating client certificate (for mTLS)..."
openssl genrsa -out "$CERT_DIR/client.key" 2048
openssl req -new \
    -key "$CERT_DIR/client.key" \
    -out "$CERT_DIR/client.csr" \
    -subj "$CLIENT_SUBJECT"
openssl x509 -req -days $DAYS_VALID \
    -in "$CERT_DIR/client.csr" \
    -CA "$CERT_DIR/ca.crt" \
    -CAkey "$CERT_DIR/ca.key" \
    -CAcreateserial \
    -out "$CERT_DIR/client.crt"

echo "  -> $CERT_DIR/client.crt (client certificate)"
echo "  -> $CERT_DIR/client.key (client private key)"

# ── Cleanup ─────────────────────────────────────────────────────────────────

rm -f "$CERT_DIR"/*.csr "$CERT_DIR"/*.cnf "$CERT_DIR"/*.srl

# ── Set permissions ─────────────────────────────────────────────────────────

chmod 600 "$CERT_DIR"/*.key
chmod 644 "$CERT_DIR"/*.crt

echo ""
echo "=== Done ==="
echo ""
echo "Next steps:"
echo "  1. Copy $CERT_DIR/ca.crt to Android app assets/certs/ca.crt"
echo "  2. Copy $CERT_DIR/server.* to broker machine"
echo "  3. For mTLS: copy $CERT_DIR/client.* to each POS device"
echo "  4. Generate per-device client certs for production (use this script as template)"
echo ""
echo "Verify with:"
echo "  openssl verify -CAfile $CERT_DIR/ca.crt $CERT_DIR/server.crt"
echo "  openssl verify -CAfile $CERT_DIR/ca.crt $CERT_DIR/client.crt"
