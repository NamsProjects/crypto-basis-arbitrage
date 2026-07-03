import os
import json
import time
import base64
import jwt
import requests
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
from cryptography.hazmat.primitives.asymmetric.ec import derive_private_key, SECP256R1
from cryptography.hazmat.primitives.serialization import load_pem_private_key, load_der_private_key
from dotenv import load_dotenv

load_dotenv()

API_BASE  = "https://api.coinbase.com"
KEY_FILE  = os.path.join(os.path.dirname(__file__), "coinbase_key.json")
KEY_FILE2 = os.path.join(os.path.dirname(__file__), "coinbase_key2.json")

CRYPTO_UNDERLYINGS = {
    "BTC", "ETH", "SOL", "XRP", "LTC", "BCH", "DOGE",
    "XAU", "XAG",
}


def _load_credentials(secondary: bool = False):
    # Try JSON key file first (must be non-empty)
    json_file = KEY_FILE2 if secondary else KEY_FILE
    if os.path.exists(json_file) and os.path.getsize(json_file) > 0:
        with open(json_file) as f:
            data = json.load(f)
        return data["name"], data["privateKey"]

    # Parse .env manually to handle multiline private keys
    # Primary:   COINBASE_API_KEY_NAME  / COINBASE_PRIVATE_KEY
    # Secondary: COINBASE_API_KEY_NAME_2 / COINBASE_PRIVATE_KEY_2  ← PUT 2ND KEY HERE
    name_var = "COINBASE_API_KEY_NAME_2" if secondary else "COINBASE_API_KEY_NAME"
    key_var  = "COINBASE_PRIVATE_KEY_2"  if secondary else "COINBASE_PRIVATE_KEY"

    env_path = os.path.join(os.path.dirname(__file__), ".env")
    key_name, private_key = None, None
    if os.path.exists(env_path):
        with open(env_path) as f:
            for line in f:
                line = line.strip()
                if line.startswith(f"{name_var}="):
                    key_name = line.split("=", 1)[1].strip()
                elif line.startswith(f"{key_var}="):
                    private_key = line.split("=", 1)[1].strip().strip('"')
    if private_key:
        private_key = private_key.replace("\\n", "\n")
    if not key_name or not private_key:
        raise RuntimeError(f"Secondary API key not found — add {name_var} and {key_var} to .env")
    return key_name, private_key


def _load_raw_key(raw: bytes):
    """Try all known Coinbase raw key formats, return (private_key, algorithm)."""
    # 1. DER-encoded EC key
    try:
        return load_der_private_key(raw, password=None), "ES256"
    except Exception:
        pass
    # 2. Ed25519 raw seed — 32 bytes, or 64 bytes (seed + public key concatenated)
    seed = raw if len(raw) == 32 else raw[:32] if len(raw) == 64 else None
    if seed:
        try:
            return Ed25519PrivateKey.from_private_bytes(seed), "EdDSA"
        except Exception:
            pass
    # 3. Raw EC P-256 scalar (last 32 bytes)
    try:
        scalar = int.from_bytes(raw[-32:], "big")
        return derive_private_key(scalar, SECP256R1()), "ES256"
    except Exception:
        pass
    raise ValueError(f"Cannot load secondary key: unrecognized format ({len(raw)} bytes)")


def _build_jwt(method: str, path: str, secondary: bool = False) -> str:
    key_name, private_key_str = _load_credentials(secondary)

    if private_key_str.startswith("-----"):
        # PEM format (EC key, primary account)
        private_key = load_pem_private_key(private_key_str.encode(), password=None)
        algorithm = "ES256"
    else:
        raw = base64.b64decode(private_key_str)
        private_key, algorithm = _load_raw_key(raw)

    payload = {
        "sub": key_name,
        "iss": "coinbase-cloud",
        "nbf": int(time.time()),
        "exp": int(time.time()) + 120,
        "uri": f"{method} api.coinbase.com{path}",
    }

    token = jwt.encode(payload, private_key, algorithm=algorithm, headers={"kid": key_name})
    return token


def get(path: str, params=None, secondary: bool = False) -> dict:
    """params may be a dict or a list of (key, value) tuples for repeated keys."""
    token = _build_jwt("GET", path, secondary)
    resp = requests.get(
        API_BASE + path,
        headers={"Authorization": f"Bearer {token}"},
        params=params,
        timeout=10,
    )
    resp.raise_for_status()
    return resp.json()
