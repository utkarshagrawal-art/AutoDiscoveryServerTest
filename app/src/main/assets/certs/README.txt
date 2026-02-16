Place your CA certificate here as "ca.crt" (PEM format).

Generate it using: server/generate_certs.sh
Then copy: server/certs/ca.crt -> here

This certificate is used by the Android app to verify the MQTT broker's identity.
Without it, the app falls back to system trust store (fine for publicly-signed certs)
or insecure mode (development only).
